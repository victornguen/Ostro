//! Sign-in by tokens that an OpenID Connect provider signed.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::{Context, anyhow, bail, ensure};
use base64::Engine as _;
use base64::prelude::BASE64_STANDARD as BASE64;
use jsonwebtoken::dangerous::insecure_decode_claims;
use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::jwk::{AlgorithmParameters, EllipticCurve, Jwk, KeyAlgorithm, PublicKeyUse};
use jsonwebtoken::{Algorithm, DecodingKey, DecodingKeyKind, Header, Validation, decode, decode_header};
use ostro_http::Client;
use serde::Deserialize;
use serde_json::{Map, Value as Json};
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, sleep};
use tonic::Status;
use tracing::{info, warn};

use crate::identity::{Outsider, encrypted, is_name};
use crate::outside::word_of;

/// How often the keys are fetched, whatever is asked.
const EVERY: Duration = Duration::from_secs(600);
/// How long after a fetch for a key that was not held the next one is made for such a reason. Anybody can name a key.
const AGAIN: Duration = Duration::from_secs(60);
/// How long after a fetch that failed the next one is, at first. It doubles up to [`AGAIN`].
const RETRY: Duration = Duration::from_secs(1);
/// How many keys are held. Anybody can send a token for which each with one name is tried.
const MOST_KEYS: usize = 100;
/// The shortest RSA key that counts, in bytes: 2048 bits.
const SHORTEST_RSA: usize = 256;
/// The most that the clocks may be said to differ, in seconds. A token is good for that long after it expired.
const MOST_LEEWAY: u32 = 600;
/// How much is logged of the issuer that discovery names, in characters.
const MOST_SHOWN: usize = 200;

/// The setting that allows plain HTTP, and what comes of it.
const PLAIN: &str = "OSTRO_OIDC_INSECURE_HTTP";
const WHY: &str = "whoever can alter that answer can sign tokens";

/// Those of the console's own client at the provider.
pub const CLIENT: &str = "OSTRO_OIDC_CLIENT_ID";
const SECRET: &str = "OSTRO_OIDC_CLIENT_SECRET_FILE";
const SCOPES: &str = "OSTRO_OIDC_SCOPES";
const AUTH_URL: &str = "OSTRO_OIDC_AUTH_URL";
const TOKEN_URL: &str = "OSTRO_OIDC_TOKEN_URL";
/// The scope without which a provider gives no ID token.
const OPENID: &str = "openid";
/// How long after discovery failed for a sign-in it is asked again for one.
const PAUSE: Duration = Duration::from_secs(5);
/// How many codes are exchanged at a time. Anybody can come with one.
const MOST_EXCHANGES: usize = 64;

const UNSIGNED: &str = "no such token is known here, and it is no signed token (JWT) with an algorithm that is accepted: \
                        RS256, RS384, RS512, PS256, PS384, PS512, ES256 or ES384";

/// Those of an RSA key. One of an elliptic curve has its curve's alone.
const RSA: [Algorithm; 6] =
    [Algorithm::RS256, Algorithm::RS384, Algorithm::RS512, Algorithm::PS256, Algorithm::PS384, Algorithm::PS512];

/// What a token must say, and where it says who it is of.
#[derive(Clone)]
struct Rules {
    issuer: String,
    audiences: Vec<String>,
    clients: Vec<String>,
    names: Vec<String>,
    /// Whether an address that the provider does not call verified may name a caller.
    unverified_email: bool,
    groups: String,
    leeway: f64,
}

/// One of the provider's keys.
struct Key {
    id: Option<String>,
    /// Those that its type, and the provider, have it for.
    algorithms: Vec<Algorithm>,
    public: DecodingKey,
}

/// Why a token is not taken.
#[derive(Debug, PartialEq)]
enum Refused {
    /// None is held.
    NoKeys,
    /// It names a key that is not held.
    UnknownKey,
    For(String),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoKeys => "the sign-in provider's keys are not available",
            Self::UnknownKey => "the token is signed with a key that the sign-in provider does not have",
            Self::For(why) => why,
        })
    }
}

fn refused<T>(why: impl Into<String>) -> Result<T, Refused> {
    Err(Refused::For(why.into()))
}

/// The keys of a set that can sign a token, if any. One that cannot, or that is not understood, is left out alone.
fn keys(set: &[u8]) -> anyhow::Result<Vec<Key>> {
    #[derive(Deserialize)]
    struct Set {
        keys: Vec<Json>,
    }
    // Without the reason, which may repeat all of it.
    let set: Set = serde_json::from_slice(set).ok().context("they are no set of keys (JWKS)")?;
    let mut keys: Vec<_> = set.keys.into_iter().filter_map(Key::from).collect();
    if keys.len() > MOST_KEYS {
        warn!("the sign-in provider has {} keys that can sign a token, and the first {MOST_KEYS} are held", keys.len());
        keys.truncate(MOST_KEYS);
    }
    Ok(keys)
}

impl Key {
    fn from(key: Json) -> Option<Self> {
        let key: Jwk = serde_json::from_value(key).ok()?;
        if key.common.public_key_use.as_ref().is_some_and(|use_of| *use_of != PublicKeyUse::Signature) {
            return None;
        }
        // The key's type decides, and never the token alone: a public key is no shared secret.
        let mut algorithms = match &key.algorithm {
            AlgorithmParameters::RSA(_) => RSA.to_vec(),
            AlgorithmParameters::EllipticCurve(curve) if curve.curve == EllipticCurve::P256 => vec![Algorithm::ES256],
            AlgorithmParameters::EllipticCurve(curve) if curve.curve == EllipticCurve::P384 => vec![Algorithm::ES384],
            _ => return None,
        };
        algorithms.retain(|one| key.common.key_algorithm.is_none_or(|only| only == KeyAlgorithm::from(*one)));
        // Together they may be as long as two of the right length.
        if let AlgorithmParameters::EllipticCurve(point) = &key.algorithm
            && point.x.len() != point.y.len()
        {
            return None;
        }
        let public = DecodingKey::from_jwk(&key).ok()?;
        let whole = match (public.kind(), &algorithms[..]) {
            (_, []) => false,
            (DecodingKeyKind::RsaModulusExponent { n, .. }, _) => {
                n.iter().skip_while(|byte| **byte == 0).count() >= SHORTEST_RSA
            }
            // The byte that says that both halves of the point follow, and they.
            (DecodingKeyKind::SecretOrDer(point), [Algorithm::ES256]) => point.len() == 1 + 2 * 32,
            (DecodingKeyKind::SecretOrDer(point), _) => point.len() == 1 + 2 * 48,
        };
        whole.then_some(Self { id: key.common.key_id, algorithms, public })
    }
}

impl Rules {
    /// Whose `token` this is, if one of `keys` signed it and it says what it must at `now`.
    fn check(&self, token: &str, keys: &[Key], now: f64) -> Result<Outsider, Refused> {
        let claims = self.claims(token, keys, now)?;
        let holds = |names: &[String], one: &Json| one.as_str().is_some_and(|one| names.iter().any(|name| name == one));
        if !self.audiences.is_empty() {
            let of = claims.get("aud").map(several).unwrap_or_default();
            if !of.iter().any(|one| holds(&self.audiences, one)) {
                return refused("the token is not for this application: its `aud` has none of OSTRO_OIDC_AUDIENCES");
            }
        }
        if !self.clients.is_empty() && !claims.get("azp").is_some_and(|one| holds(&self.clients, one)) {
            return refused("the token is not for this application: its `azp` is none of OSTRO_OIDC_CLIENTS");
        }
        self.whose(&claims)
    }

    /// Whom the provider signed in, by the ID token that it gave the client `client` for the sign-in of this `nonce`.
    fn check_id(&self, token: &str, keys: &[Key], now: f64, client: &str, nonce: &str) -> Result<Outsider, Refused> {
        let claims = self.claims(token, keys, now)?;
        if !claims.get("aud").map(several).unwrap_or_default().iter().any(|one| one == client) {
            return refused("the ID token is not for this console: its `aud` does not have OSTRO_OIDC_CLIENT_ID");
        }
        if claims.get("azp").is_some_and(|one| one != client) {
            return refused("the ID token is not for this console: its `azp` is not OSTRO_OIDC_CLIENT_ID");
        }
        // Else one that was given for another sign-in could be put in the place of this one's.
        if claims.get("nonce").is_none_or(|one| one != nonce) {
            return refused("the ID token is not of this sign-in: its `nonce` is another");
        }
        self.whose(&claims)
    }

    fn whose(&self, claims: &Map<String, Json>) -> Result<Outsider, Refused> {
        Ok((self.name(claims)?, self.groups(claims)))
    }

    /// What `token` says, if one of `keys` signed it, it is from the issuer and good at `now`. Whom it is for is not
    /// looked at.
    fn claims(&self, token: &str, keys: &[Key], now: f64) -> Result<Map<String, Json>, Refused> {
        let unsigned = |_| Refused::For(UNSIGNED.into());
        let header = decode_header(token).map_err(unsigned)?;
        if !RSA.contains(&header.alg) && ![Algorithm::ES256, Algorithm::ES384].contains(&header.alg) {
            return refused(UNSIGNED);
        }
        // Before the signature, of the same bytes: another provider's token is not worth a fetch of the keys, and its
        // bearer is told what is wrong with it.
        let stated: Map<String, Json> = insecure_decode_claims(token).map_err(unsigned)?;
        if stated.get("iss").and_then(Json::as_str) != Some(&self.issuer) {
            return refused(format!("the token is not from the issuer {:?}", self.issuer));
        }
        let keys = self.named(&header, keys)?;

        // Nothing but the signature: its checks of the claims take a list of issuers, and have no clock but the
        // system's.
        let mut signature = Validation::new(header.alg);
        signature.required_spec_claims.clear();
        (signature.validate_exp, signature.validate_aud) = (false, false);
        let checked = first_that_fits(&keys, |key| decode::<Map<String, Json>>(token, &key.public, &signature));
        let claims = match checked.ok_or(Refused::UnknownKey)? {
            Ok(token) => token.claims,
            Err(error) if *error.kind() == ErrorKind::InvalidSignature => {
                return refused("the token's signature is not of the key that it names");
            }
            Err(error) => return Err(unsigned(error)),
        };

        let Some(expires) = claims.get("exp").and_then(Json::as_f64) else {
            return refused("the token does not say when it expires (`exp`)");
        };
        if now >= expires + self.leeway {
            return refused("the token has expired");
        }
        match claims.get("nbf").map(Json::as_f64) {
            Some(None) => return refused("the token's `nbf` is not a time"),
            Some(Some(begins)) if begins > now + self.leeway => return refused("the token is not valid yet (`nbf`)"),
            _ => {}
        }
        Ok(claims)
    }

    /// The first claim that can name the caller. Where people set their own address, one that nobody verified would let
    /// them take another's name.
    fn name(&self, claims: &Map<String, Json>) -> Result<String, Refused> {
        let verified = self.unverified_email || claims.get("email_verified") == Some(&Json::Bool(true));
        let mut unverified = "";
        for claim in &self.names {
            match claims.get(claim).and_then(Json::as_str).filter(|name| is_name(name)) {
                Some(_) if claim == "email" && !verified => unverified = ": its e-mail address is not verified",
                // ASCII alone: the lower case of another letter may be a letter of somebody else's name.
                Some(name) => return Ok(name.to_ascii_lowercase()),
                None => {}
            }
        }
        refused(format!("none of OSTRO_OIDC_NAME_CLAIMS names the caller in this token{unverified}"))
    }

    /// The keys that a token names and that are for its algorithm. A provider may have several with one name.
    fn named<'a>(&self, header: &Header, keys: &'a [Key]) -> Result<Vec<&'a Key>, Refused> {
        let mut named: Vec<_> = match &header.kid {
            Some(id) => keys.iter().filter(|key| key.id.as_ref() == Some(id)).collect(),
            None if keys.len() == 1 => vec![&keys[0]],
            None => return refused("the token does not name its key (`kid`), and the provider has several"),
        };
        if named.is_empty() {
            return Err(Refused::UnknownKey);
        }
        named.retain(|key| key.algorithms.contains(&header.alg));
        if named.is_empty() {
            return refused("the token's algorithm is not one of the key that it names");
        }
        Ok(named)
    }

    fn groups(&self, claims: &Map<String, Json>) -> Vec<String> {
        // The whole of it first: a claim's name may have dots of its own, as a URL has.
        let value = claims.get(&self.groups).or_else(|| {
            let mut steps = self.groups.split('.');
            let first = claims.get(steps.next()?)?;
            steps.try_fold(first, |value, step| value.get(step))
        });
        let groups = value.map(several).unwrap_or_default().iter().filter_map(Json::as_str);
        let groups = groups.map(|group| group.strip_prefix('/').unwrap_or(group));
        groups.filter(|group| !group.is_empty()).map(str::to_owned).collect()
    }
}

/// What `check` gives for the first of `keys` that it takes, or else its last error. `None`: there is no key.
fn first_that_fits<K, T, E>(keys: &[K], check: impl FnMut(&K) -> Result<T, E>) -> Option<Result<T, E>> {
    let mut last = None;
    for checked in keys.iter().map(check) {
        let fits = checked.is_ok();
        last = Some(checked);
        if fits {
            break;
        }
    }
    last
}

/// The members of a list, or the one value that is there without one.
fn several(value: &Json) -> &[Json] {
    value.as_array().map_or(std::slice::from_ref(value), Vec::as_slice)
}

/// Where the provider's keys are.
// ponytail: one provider; a second needs a list of them, each with rules of its own. A webhook covers it meanwhile.
struct Provider {
    http: Client,
    issuer: String,
    /// `None`: discovery says it.
    keys: Option<String>,
    /// Whether it may be asked over plain HTTP.
    plain: bool,
}

impl Provider {
    async fn keys(&self) -> anyhow::Result<Vec<Key>> {
        let url = match &self.keys {
            Some(url) => url.clone(),
            None => self.discovered().await.context("discovery")?,
        };
        keys(&self.answer(&url).await.context("the keys")?).context("the keys")
    }

    async fn discovered(&self) -> anyhow::Result<String> {
        let keys = named(&self.discovery().await?, "jwks_uri")?;
        encrypted("its jwks_uri", &keys, self.plain, PLAIN, WHY)?;
        Ok(keys)
    }

    /// What the provider says of itself.
    async fn discovery(&self) -> anyhow::Result<Map<String, Json>> {
        let url = format!("{}/.well-known/openid-configuration", self.issuer.trim_end_matches('/'));
        let said = serde_json::from_slice(&self.answer(&url).await?).ok().context("it is no JSON object")?;
        let issuer = named(&said, "issuer")?;
        // Its tokens would have that name, so none would be taken.
        if issuer != self.issuer {
            let shown: String = issuer.chars().take(MOST_SHOWN).collect();
            bail!("it is of the issuer {shown:?}, and OSTRO_OIDC_ISSUER is {:?}", self.issuer);
        }
        Ok(said)
    }

    async fn answer(&self, url: &str) -> anyhow::Result<Vec<u8>> {
        let answer = self.http.get(url, &[("accept", "application/json")]).await?;
        ensure!(answer.status == 200, "it answered {}", answer.status);
        Ok(answer.body)
    }
}

/// What discovery has under this name.
fn named(said: &Map<String, Json>, name: &str) -> anyhow::Result<String> {
    Ok(said.get(name).and_then(Json::as_str).with_context(|| format!("it names no {name}"))?.to_owned())
}

/// Where the provider signs people in for a client, and how the client says there who it is.
#[derive(Clone, Debug)]
struct Endpoints {
    auth: String,
    token: String,
    /// Whether the secret goes in a header, and not in the form.
    basic: bool,
}

/// Why a sign-in at the provider lets nobody in. Neither repeats what the provider said.
#[derive(Debug)]
pub enum NotSignedIn {
    /// It may do so later.
    Silent(anyhow::Error),
    Refused(String),
}

/// The console as a client of the provider: people sign in by its code flow (RFC 6749, 4.1, with the proof of RFC 7636).
pub struct Web {
    provider: Arc<Provider>,
    client: String,
    /// The file of its secret. `None`: it has none, and the proof has to do.
    secret: Option<PathBuf>,
    scopes: String,
    /// `None`: discovery says it.
    auth: Option<String>,
    token: Option<String>,
    /// What discovery said last, or why it said nothing. One asks it while others wait for the answer.
    found: Mutex<Option<(Instant, Result<Endpoints, String>)>>,
    /// Of the codes that are exchanged at a time.
    places: Semaphore,
}

impl Web {
    /// The settings that are for this alone, without [`CLIENT`], which begins it.
    pub const SETTINGS: [&str; 4] = [SECRET, SCOPES, AUTH_URL, TOKEN_URL];

    /// By the settings `get` gives. `None`: nobody signs in at the console through the provider.
    async fn from(get: impl Fn(&str) -> Option<String>, provider: Arc<Provider>) -> anyhow::Result<Option<Self>> {
        let Some(client) = get(CLIENT) else { return Ok(None) };
        ensure!(!client.trim().is_empty(), "{CLIENT} is set and names nothing");
        let secret = get(SECRET).map(PathBuf::from);
        let given = get(SCOPES).unwrap_or_else(|| "openid profile email".into());
        let mut scopes: Vec<_> = given.split_whitespace().collect();
        if !scopes.contains(&OPENID) {
            scopes.insert(0, OPENID);
        }
        let (auth, token) = (get(AUTH_URL), get(TOKEN_URL));
        for (name, url) in [(AUTH_URL, &auth), (TOKEN_URL, &token)] {
            if let Some(url) = url {
                endpoint(name, url, provider.plain)?;
            }
        }
        let (scopes, found, places) = (scopes.join(" "), Mutex::default(), Semaphore::new(MOST_EXCHANGES));
        let web = Self { provider, client, secret, scopes, auth, token, found, places };
        // It is read again for every sign-in. This is for whoever starts the server.
        web.secret().await?;
        Ok(Some(web))
    }

    async fn secret(&self) -> anyhow::Result<Option<String>> {
        match &self.secret {
            Some(file) => Ok(Some(word_of(SECRET, file).await?)),
            None => Ok(None),
        }
    }

    async fn endpoints(&self) -> anyhow::Result<Endpoints> {
        if let (Some(auth), Some(token)) = (self.auth.clone(), self.token.clone()) {
            return Ok(Endpoints { auth, token, basic: true });
        }
        let mut found = self.found.lock().await;
        let lately = found.as_ref().filter(|(since, said)| since.elapsed() < if said.is_ok() { EVERY } else { PAUSE });
        let said = match lately {
            Some((_, said)) => said.clone(),
            None => {
                let said = self.discovered().await.map_err(|error| format!("{error:#}"));
                found.insert((Instant::now(), said)).1.clone()
            }
        };
        said.map_err(anyhow::Error::msg).context("discovery")
    }

    async fn discovered(&self) -> anyhow::Result<Endpoints> {
        let said = self.provider.discovery().await?;
        let of = |set: &Option<String>, name: &str| match set {
            Some(url) => Ok(url.clone()),
            None => {
                let url = named(&said, name)?;
                endpoint(&format!("its {name}"), &url, self.provider.plain)?;
                Ok::<_, anyhow::Error>(url)
            }
        };
        let (auth, token) = (of(&self.auth, "authorization_endpoint")?, of(&self.token, "token_endpoint")?);
        // It may leave them out, and then takes this one (OpenID Connect Discovery, 3).
        let ways = said.get("token_endpoint_auth_methods_supported").and_then(Json::as_array);
        let basic = ways.is_none_or(|ways| ways.iter().any(|way| way == "client_secret_basic"));
        Ok(Endpoints { auth, token, basic })
    }

    /// Where the browser goes to sign in, and comes `back` from with a code.
    pub async fn begin(&self, back: &str, state: &str, nonce: &str, challenge: &str) -> anyhow::Result<String> {
        let auth = self.endpoints().await?.auth;
        let mut query = form_urlencoded::Serializer::new(String::new());
        query.extend_pairs([
            ("response_type", "code"),
            ("client_id", &self.client),
            ("redirect_uri", back),
            ("scope", &self.scopes),
            ("state", state),
            ("nonce", nonce),
            ("code_challenge", challenge),
            ("code_challenge_method", "S256"),
        ]);
        let joint = if auth.contains('?') { '&' } else { '?' };
        Ok(format!("{auth}{joint}{}", query.finish()))
    }

    /// The ID token that the provider gives for this code, unchecked.
    async fn exchange(&self, back: &str, code: &str, verifier: &str) -> Result<String, NotSignedIn> {
        let silent = NotSignedIn::Silent;
        let Ok(_place) = self.places.try_acquire() else {
            return Err(silent(anyhow!("{MOST_EXCHANGES} sign-ins are waiting for it already")));
        };
        let to = self.endpoints().await.map_err(silent)?;
        let secret = self.secret().await.map_err(silent)?;
        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", back),
            ("code_verifier", verifier),
        ];
        let mut headers = vec![("accept", "application/json")];
        let basic;
        match &secret {
            Some(secret) if to.basic => {
                // Each as in a form first: a colon would end the client's name (RFC 6749, 2.3.1).
                let encoded = |text: &str| form_urlencoded::byte_serialize(text.as_bytes()).collect::<String>();
                basic = format!("Basic {}", BASE64.encode(format!("{}:{}", encoded(&self.client), encoded(secret))));
                headers.push(("authorization", &basic));
            }
            Some(secret) => form.extend([("client_id", &*self.client), ("client_secret", secret)]),
            None => form.push(("client_id", &self.client)),
        }
        let answer = self.provider.http.post_form(&to.token, &headers, &form).await;
        let answer = answer.context("the token endpoint").map_err(silent)?;
        let said: Json = serde_json::from_slice(&answer.body).unwrap_or_default();
        let refused = |why: String| Err(NotSignedIn::Refused(why));
        match answer.status {
            200 => match said.get("id_token").and_then(Json::as_str) {
                Some(token) => Ok(token.to_owned()),
                None => refused("the sign-in provider gave no ID token".into()),
            },
            status @ 500.. => Err(silent(anyhow!("the token endpoint answered {status}"))),
            status => {
                let code = said.get("error").and_then(Json::as_str).and_then(known_error);
                let code = code.map(|code| format!(" ({code})")).unwrap_or_default();
                refused(format!("the sign-in provider's token endpoint answered {status}{code}"))
            }
        }
    }
}

/// An error unless this is where a person, or a code, can be sent.
fn endpoint(name: &str, url: &str, plain: bool) -> anyhow::Result<()> {
    encrypted(name, url, plain, PLAIN, "whoever is on its way can sign in as somebody else")?;
    // What is added to it would be a part of that.
    ensure!(!url.contains('#'), "{name} has a fragment (`#`)");
    Ok(())
}

/// The code of an error, if it is one that the standards name. Any other is the provider's own text.
pub fn known_error(code: &str) -> Option<&'static str> {
    const KNOWN: [&str; 15] = [
        "access_denied",
        "invalid_client",
        "invalid_grant",
        "invalid_request",
        "invalid_scope",
        "server_error",
        "temporarily_unavailable",
        "unauthorized_client",
        "unsupported_grant_type",
        "unsupported_response_type",
        "interaction_required",
        "login_required",
        "account_selection_required",
        "consent_required",
        "request_not_supported",
    ];
    KNOWN.into_iter().find(|known| *known == code)
}

/// The names in the setting `name`, separated by commas. One that is set and has none is a mistake: left out without
/// a word, it could take a check with it.
pub fn names(get: &impl Fn(&str) -> Option<String>, name: &str) -> anyhow::Result<Option<Vec<String>>> {
    let Some(value) = get(name) else { return Ok(None) };
    let names = value.split(',').map(str::trim).filter(|one| !one.is_empty());
    let names: Vec<_> = names.map(str::to_owned).collect();
    ensure!(!names.is_empty(), "{name} is set and names nothing");
    Ok(Some(names))
}

/// Seconds since 1970, as a token has them.
fn now() -> f64 {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs_f64()
}

/// Asks whose a token is, by the provider's keys, which a task of its own fetches while there is somebody to ask.
pub struct Oidc {
    rules: Rules,
    /// None before the first came, and while the provider has none that can be used.
    held: watch::Receiver<Vec<Key>>,
    /// Asks for the keys to be fetched again. What is sent is dropped when they were, or when it is too soon.
    wanted: mpsc::Sender<oneshot::Sender<()>>,
    /// By what people sign in at the console, if they do.
    web: Option<Box<Web>>,
}

impl Oidc {
    /// Each setting of this way to sign in.
    pub const SETTINGS: [&str; 14] = [
        "OSTRO_OIDC_ISSUER",
        "OSTRO_OIDC_JWKS_URL",
        "OSTRO_OIDC_AUDIENCES",
        "OSTRO_OIDC_CLIENTS",
        "OSTRO_OIDC_NAME_CLAIMS",
        "OSTRO_OIDC_UNVERIFIED_EMAIL",
        "OSTRO_OIDC_GROUPS_CLAIM",
        "OSTRO_OIDC_LEEWAY_S",
        PLAIN,
        CLIENT,
        SECRET,
        SCOPES,
        AUTH_URL,
        TOKEN_URL,
    ];

    /// By the settings `get` gives. The provider is not waited for: the server has other callers and other work.
    pub async fn from(get: impl Fn(&str) -> Option<String>, http: Client) -> anyhow::Result<Self> {
        let plain = get(PLAIN).is_some_and(|plain| plain == "yes");
        let issuer = get("OSTRO_OIDC_ISSUER").context("OSTRO_AUTH=oidc needs OSTRO_OIDC_ISSUER")?;
        encrypted("OSTRO_OIDC_ISSUER", &issuer, plain, PLAIN, WHY)?;
        let keys = get("OSTRO_OIDC_JWKS_URL");
        if let Some(url) = &keys {
            encrypted("OSTRO_OIDC_JWKS_URL", url, plain, PLAIN, WHY)?;
        }
        let audiences = names(&get, "OSTRO_OIDC_AUDIENCES")?.unwrap_or_default();
        let clients = names(&get, "OSTRO_OIDC_CLIENTS")?.unwrap_or_default();
        ensure!(
            !audiences.is_empty() || !clients.is_empty(),
            "OSTRO_AUTH=oidc needs OSTRO_OIDC_AUDIENCES or OSTRO_OIDC_CLIENTS: without either, a token that the \
             provider gave to any other application would sign in here"
        );
        let usual = || ["preferred_username", "sub"].map(str::to_owned).into();
        let groups = get("OSTRO_OIDC_GROUPS_CLAIM").unwrap_or_else(|| "groups".into());
        ensure!(!groups.trim().is_empty(), "OSTRO_OIDC_GROUPS_CLAIM is set and names nothing");
        let leeway = get("OSTRO_OIDC_LEEWAY_S").map_or(Ok(60), |leeway| leeway.parse::<u32>());
        let leeway = leeway.context("OSTRO_OIDC_LEEWAY_S is not a number of seconds")?;
        ensure!(
            leeway <= MOST_LEEWAY,
            "OSTRO_OIDC_LEEWAY_S is more than {MOST_LEEWAY}: a token would be good for so many seconds after it expired"
        );
        let rules = Rules {
            issuer: issuer.clone(),
            audiences,
            clients,
            names: names(&get, "OSTRO_OIDC_NAME_CLAIMS")?.unwrap_or_else(usual),
            unverified_email: get("OSTRO_OIDC_UNVERIFIED_EMAIL").is_some_and(|lifted| lifted == "yes"),
            groups,
            leeway: leeway.into(),
        };
        let provider = Arc::new(Provider { http, issuer, keys, plain });
        let web = Web::from(&get, provider.clone()).await?;
        let keyed = Self::new(rules, move || {
            let provider = provider.clone();
            async move { provider.keys().await }
        });
        Ok(Self { web: web.map(Box::new), ..keyed })
    }

    fn new<F>(rules: Rules, fetch: impl Fn() -> F + Send + 'static) -> Self
    where
        F: Future<Output = anyhow::Result<Vec<Key>>> + Send + 'static,
    {
        let (sender, held) = watch::channel(vec![]);
        let (wanted, asked) = mpsc::channel(1);
        tokio::spawn(keep(fetch, sender, asked));
        Self { rules, held, wanted, web: None }
    }

    pub fn web(&self) -> Option<&Web> {
        self.web.as_deref()
    }

    pub async fn caller(&self, token: &[u8]) -> Result<Outsider, Status> {
        let checked = self.with_keys(token, |token, keys| self.rules.check(token, keys, now())).await;
        checked.map_err(|refused| Status::unauthenticated(refused.to_string()))
    }

    /// Whom the provider signs in by this code. `back` and the rest are of the sign-in that it ends.
    pub async fn sign_in(
        &self,
        web: &Web,
        back: &str,
        code: &str,
        verifier: &str,
        nonce: &str,
    ) -> Result<Outsider, NotSignedIn> {
        let token = web.exchange(back, code, verifier).await?;
        let check = |token: &str, keys: &[Key]| self.rules.check_id(token, keys, now(), &web.client, nonce);
        self.with_keys(token.as_bytes(), check).await.map_err(|refused| match refused {
            Refused::NoKeys => NotSignedIn::Silent(anyhow!("{refused}")),
            refused => NotSignedIn::Refused(refused.to_string()),
        })
    }

    /// What `check` says with the keys that are held, and with newer ones if it names one that is not.
    async fn with_keys(
        &self,
        token: &[u8],
        check: impl Fn(&str, &[Key]) -> Result<Outsider, Refused>,
    ) -> Result<Outsider, Refused> {
        let token = std::str::from_utf8(token).map_err(|_| Refused::For(UNSIGNED.into()))?;
        let check = || match &self.held.borrow()[..] {
            [] => Err(Refused::NoKeys),
            keys => check(token, keys),
        };
        let checked = check();
        if checked != Err(Refused::UnknownKey) {
            return checked;
        }
        // The provider may have a new one.
        let (done, fetched) = oneshot::channel();
        if self.wanted.send(done).await.is_ok() {
            drop(fetched.await); // it says nothing but that it is over
        }
        check()
    }
}

/// Fetches the keys: at first, every ten minutes, soon after a fetch that failed, and when `wanted` asks for it and has
/// not lately. Whoever asks during a fetch waits for its end. Ends when nobody can ask any more.
async fn keep<F>(fetch: impl Fn() -> F, held: watch::Sender<Vec<Key>>, mut wanted: mpsc::Receiver<oneshot::Sender<()>>)
where
    F: Future<Output = anyhow::Result<Vec<Key>>>,
{
    let (mut retry, mut failing) = (RETRY, true);
    let (mut asked, mut waiting) = (None::<Instant>, None);
    loop {
        let failed = match fetch().await {
            Ok(keys) => {
                if keys.is_empty() {
                    warn!(
                        "the sign-in provider has no key that can sign a token: nobody signs in with one until it publishes \
                         a key that can be used, and the next look is in {retry:?}"
                    );
                } else if failing {
                    info!(keys = keys.len(), "the sign-in provider's keys are here");
                }
                // Its word, also when it takes back what it gave: a key may have been stolen.
                let none = keys.is_empty();
                held.send_replace(keys);
                none
            }
            Err(error) => {
                let kept =
                    if held.borrow().is_empty() { "nobody signs in" } else { "those it gave before still count" };
                warn!("cannot fetch the sign-in provider's keys, {kept}, and the next try is in {retry:?}: {error:#}");
                true
            }
        };
        failing = failed;
        let next = if failed { retry } else { EVERY };
        retry = if failed { (2 * retry).min(AGAIN) } else { RETRY };
        drop(waiting);
        let next = sleep(next);
        tokio::pin!(next);
        waiting = loop {
            tokio::select! {
                () = &mut next => break None,
                one = wanted.recv() => {
                    let Some(one) = one else { return };
                    // Dropped otherwise, which tells that there is nothing new.
                    if asked.is_none_or(|asked| asked.elapsed() >= AGAIN) {
                        asked = Some(Instant::now());
                        break Some(one);
                    }
                }
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use jsonwebtoken::{EncodingKey, encode};
    use rsa::Generate as _;
    use rsa::pkcs1::EncodeRsaPrivateKey as _;
    use serde_json::json;

    use super::*;

    const NOW: f64 = 1_800_000_000.0;
    const ISSUER: &str = "https://sso.example.com/realms/main";

    /// A key of a provider of the test's own.
    #[derive(Clone)]
    struct Signer {
        id: &'static str,
        algorithm: Algorithm,
        private: EncodingKey,
    }

    impl Signer {
        fn new(id: &'static str) -> Self {
            Self::of(id, Algorithm::ES256, &rcgen::PKCS_ECDSA_P256_SHA256)
        }

        fn of(id: &'static str, algorithm: Algorithm, curve: &'static rcgen::SignatureAlgorithm) -> Self {
            let key = rcgen::KeyPair::generate_for(curve).unwrap();
            Self { id, algorithm, private: EncodingKey::from_ec_der(&key.serialize_der()) }
        }

        /// Of 2048 bits.
        fn rsa(id: &'static str) -> Self {
            let key = rsa::PrivateKey::generate();
            let private = EncodingKey::from_rsa_der(key.to_pkcs1_der().unwrap().as_bytes());
            Self { id, algorithm: Algorithm::RS256, private }
        }

        /// As the provider publishes it.
        fn public(&self) -> Json {
            let mut key = serde_json::to_value(Jwk::from_encoding_key(&self.private, self.algorithm).unwrap()).unwrap();
            key["kid"] = self.id.into();
            key["use"] = "sig".into();
            key.as_object_mut().unwrap().remove("alg");
            key
        }

        fn sign(&self, claims: &Json) -> String {
            let header = Header { kid: Some(self.id.into()), ..Header::new(self.algorithm) };
            encode(&header, claims, &self.private).unwrap()
        }
    }

    fn set(of: &[Json]) -> Vec<Key> {
        keys(json!({"keys": of}).to_string().as_bytes()).unwrap()
    }

    fn rules() -> Rules {
        Rules {
            issuer: ISSUER.into(),
            audiences: vec![],
            clients: vec!["mobile".into(), "console".into()],
            names: ["preferred_username", "sub"].map(str::to_owned).into(),
            unverified_email: false,
            groups: "groups".into(),
            leeway: 60.0,
        }
    }

    fn claims() -> Json {
        json!({
            "iss": ISSUER, "exp": NOW + 300.0, "aud": "account", "azp": "console",
            "preferred_username": "Zo\u{eb}", "groups": ["data-eng"], "sub": "SECRET", "email_verified": false,
        })
    }

    fn with(name: &str, value: impl Into<Json>) -> Json {
        let mut claims = claims();
        claims[name] = value.into();
        claims
    }

    fn without(name: &str) -> Json {
        let mut claims = claims();
        claims.as_object_mut().unwrap().remove(name).unwrap();
        claims
    }

    /// Why this is not taken, which has nothing of what the token says.
    fn why(outcome: Result<Outsider, Refused>) -> String {
        let Err(Refused::For(why)) = outcome else { panic!("{outcome:?}") };
        assert!(!why.contains("SECRET"), "{why}");
        why
    }

    #[test]
    fn a_token_of_the_provider_gives_its_name_and_groups() {
        let signer = Signer::new("k");
        let keys = set(&[signer.public()]);
        let who = rules().check(&signer.sign(&claims()), &keys, NOW);
        assert_eq!(who, Ok(("zo\u{eb}".into(), vec!["data-eng".into()])));
    }

    #[test]
    fn a_token_is_refused_by_the_check_that_it_fails() {
        let signer = Signer::new("k");
        let keys = set(&[signer.public()]);
        let refused = |rules: &Rules, claims: &Json| why(rules.check(&signer.sign(claims), &keys, NOW));
        let taken = |rules: &Rules, claims: &Json| rules.check(&signer.sign(claims), &keys, NOW).unwrap();
        let ours = rules();

        for wrong in [
            with("iss", "https://sso.example.com/realms/SECRET"),
            with("iss", format!("{ISSUER}/")),
            with("iss", vec![ISSUER]),
            without("iss"),
        ] {
            assert!(refused(&ours, &wrong).contains(&format!("issuer {ISSUER:?}")));
        }

        for expired in [NOW - 60.0, NOW - 1e6, -1.0] {
            assert!(refused(&ours, &with("exp", expired)).contains("expired"), "{expired}");
        }
        taken(&ours, &with("exp", NOW - 59.0));
        taken(&ours, &with("exp", NOW - 59.5));
        for none in [without("exp"), with("exp", "SECRET"), with("exp", Json::Null)] {
            assert!(refused(&ours, &none).contains("`exp`"));
        }
        assert!(refused(&ours, &with("nbf", NOW + 61.0)).contains("not valid yet"));
        assert!(refused(&ours, &with("nbf", "SECRET")).contains("`nbf`"));
        taken(&ours, &with("nbf", NOW + 60.0));
        // A deployment may allow more, and none.
        taken(&Rules { leeway: 600.0, ..rules() }, &with("exp", NOW - 599.0));
        assert!(refused(&Rules { leeway: 0.0, ..rules() }, &with("exp", NOW)).contains("expired"));

        for wrong in [with("azp", "SECRET"), with("azp", vec!["console"]), without("azp")] {
            assert!(refused(&ours, &wrong).contains("OSTRO_OIDC_CLIENTS"));
        }
        taken(&ours, &with("azp", "mobile"));
        // With no word of clients that of another one does not count.
        let audience = Rules { audiences: vec!["ostro".into(), "ostro-api".into()], clients: vec![], ..rules() };
        for right in [json!("ostro"), json!("ostro-api"), json!(["account", "ostro"])] {
            taken(&audience, &with("aud", right));
        }
        for wrong in
            [json!("SECRET"), json!(["SECRET"]), json!([]), json!({"ostro": 1}), json!([["ostro"]]), json!(null)]
        {
            assert!(refused(&audience, &with("aud", wrong)).contains("OSTRO_OIDC_AUDIENCES"));
        }
        assert!(refused(&audience, &without("aud")).contains("OSTRO_OIDC_AUDIENCES"));
        // Both, where both are set.
        let both = Rules { audiences: vec!["ostro".into()], ..rules() };
        taken(&both, &with("aud", "ostro"));
        assert!(refused(&both, &claims()).contains("OSTRO_OIDC_AUDIENCES"));
        let mut other = with("aud", "ostro");
        other["azp"] = "SECRET".into();
        assert!(refused(&both, &other).contains("OSTRO_OIDC_CLIENTS"));
    }

    #[test]
    fn a_token_is_refused_whose_signature_is_not_of_a_key_of_the_provider() {
        let (signer, other) = (Signer::new("k"), Signer::new("other"));
        let keys = set(&[signer.public(), other.public()]);
        let check = |token: &str| rules().check(token, &keys, NOW);
        let good = signer.sign(&claims());

        // Another key's under this one's name, and other claims under the signature.
        let forged = Signer { id: "k", ..other.clone() }.sign(&claims());
        assert!(why(check(&forged)).contains("signature"));
        let parts: Vec<_> = good.split('.').collect();
        let changed = signer.sign(&with("preferred_username", "SECRET"));
        let changed: Vec<_> = changed.split('.').collect();
        assert!(why(check(&[parts[0], changed[1], parts[2]].join("."))).contains("signature"));
        assert!(why(check(&[parts[0], parts[1], ""].join("."))).contains("signature"));

        let unsigned = |header: Json| {
            let encoded =
                encode(&Header::new(Algorithm::HS256), &header, &EncodingKey::from_secret(b"x").unwrap()).unwrap();
            let header = encoded.split('.').nth(1).unwrap().to_owned();
            [&*header, parts[1], ""].join(".")
        };
        for none in ["none", "None", "SECRET"] {
            let token = unsigned(json!({"alg": none, "kid": "k"}));
            assert!(why(check(&token)).contains("algorithm"), "{none}");
        }
        // The public key, which anybody has, as the secret of a symmetric signature.
        let DecodingKeyKind::SecretOrDer(public) = keys[0].public.kind() else { panic!() };
        let header = Header { kid: Some("k".into()), ..Header::new(Algorithm::HS256) };
        let shared = encode(&header, &claims(), &EncodingKey::from_secret(public).unwrap()).unwrap();
        assert!(why(check(&shared)).contains("algorithm"));
        // An algorithm of keys of another type, and one that the provider does not have this key for.
        let token = unsigned(json!({"alg": "RS256", "kid": "k"}));
        assert!(why(check(&token)).contains("algorithm"));
        let mut only = signer.public();
        only["alg"] = "ES384".into();
        assert!(set(&[only]).is_empty());

        for wrong in ["", "SECRET", "SECRET.SECRET", "SECRET.SECRET.SECRET", "a.b.c.d", &format!("{good}.")] {
            assert!(why(check(wrong)).contains("signed token"), "{wrong}");
        }
        // Something that a reader must understand, and this one does not.
        let critical =
            Header { crit: Some(vec!["SECRET".into()]), kid: Some("k".into()), ..Header::new(Algorithm::ES256) };
        assert!(why(check(&encode(&critical, &claims(), &signer.private).unwrap())).contains("signed token"));

        assert_eq!(check(&Signer::new("SECRET").sign(&claims())), Err(Refused::UnknownKey));
        // Of another provider, whose keys are not worth a fetch.
        let foreign = Signer::new("SECRET").sign(&with("iss", "https://other.example.com"));
        assert!(why(check(&foreign)).contains("issuer"));
    }

    #[test]
    fn a_token_that_names_no_key_is_tried_against_the_only_one() {
        let (signer, other) = (Signer::new("k"), Signer::new("other"));
        let unnamed = |signer: &Signer| encode(&Header::new(Algorithm::ES256), &claims(), &signer.private).unwrap();
        let one = set(&[signer.public()]);
        rules().check(&unnamed(&signer), &one, NOW).unwrap();
        assert!(why(rules().check(&unnamed(&other), &one, NOW)).contains("signature"));
        let two = set(&[signer.public(), other.public()]);
        assert!(why(rules().check(&unnamed(&signer), &two, NOW)).contains("`kid`"));
    }

    /// Its rule is its own: neither the audiences nor the clients of a bearer's token count, nor does it widen them.
    #[test]
    fn an_id_token_is_for_the_client_that_asked_and_of_the_sign_in_that_it_ends() {
        let signer = Signer::new("k");
        let keys = set(&[signer.public()]);
        let rules = Rules { audiences: vec!["ostro".into()], clients: vec!["mobile".into()], ..rules() };
        let with = |changed: Json| {
            let mut claims = claims();
            claims["aud"] = "console".into();
            claims["nonce"] = "n".into();
            for (name, value) in changed.as_object().unwrap() {
                claims[name] = value.clone();
            }
            claims.as_object_mut().unwrap().retain(|_, value| !value.is_null());
            signer.sign(&claims)
        };
        let check = |changed: Json| rules.check_id(&with(changed), &keys, NOW, "console", "n");
        for right in [json!({}), json!({"azp": null}), json!({"aud": ["other", "console"]})] {
            assert_eq!(check(right.clone()), Ok(("zo\u{eb}".into(), vec!["data-eng".into()])), "{right}");
        }
        assert!(why(rules.check(&with(json!({})), &keys, NOW)).contains("OSTRO_OIDC_AUDIENCES"));
        for (wrong, said) in [
            (json!({"aud": "SECRET"}), "`aud`"),
            (json!({"aud": "ostro"}), "`aud`"),
            (json!({"aud": []}), "`aud`"),
            (json!({"aud": null}), "`aud`"),
            (json!({"aud": [["console"]]}), "`aud`"),
            (json!({"azp": "mobile"}), "`azp`"),
            (json!({"azp": ["console"]}), "`azp`"),
            (json!({"nonce": "SECRET"}), "`nonce`"),
            (json!({"nonce": ["n"]}), "`nonce`"),
            (json!({"nonce": null}), "`nonce`"),
            (json!({"iss": "https://SECRET.example.com"}), "issuer"),
            (json!({"exp": NOW - 60.0}), "expired"),
        ] {
            assert!(why(check(wrong.clone())).contains(said), "{wrong}");
        }
        let forged = Signer { id: "k", ..Signer::new("other") }.sign(&claims());
        assert!(why(rules.check_id(&forged, &keys, NOW, "console", "n")).contains("signature"));
    }

    /// As while a provider replaces its key and leaves the name.
    #[test]
    fn a_token_is_of_any_of_the_keys_with_the_name_that_it_gives() {
        let (first, second) = (Signer::new("k"), Signer::new("k"));
        let mut far = Signer::of("k", Algorithm::ES384, &rcgen::PKCS_ECDSA_P384_SHA384);
        let keys = set(&[far.public(), first.public(), second.public()]);
        for signer in [&first, &second, &far] {
            rules().check(&signer.sign(&claims()), &keys, NOW).unwrap();
        }
        assert!(why(rules().check(&Signer::new("k").sign(&claims()), &keys, NOW)).contains("signature"));
        far.id = "other";
        assert_eq!(rules().check(&far.sign(&claims()), &keys, NOW), Err(Refused::UnknownKey));
    }

    #[test]
    fn no_key_is_tried_after_the_first_that_fits() {
        let try_all = |keys: &[u8]| {
            let mut tried = vec![];
            let found = first_that_fits(keys, |key| {
                tried.push(*key);
                if *key > 10 { Ok(*key) } else { Err(*key) }
            });
            (found, tried)
        };
        assert_eq!(try_all(&[1, 2, 11, 3, 12]), (Some(Ok(11)), vec![1, 2, 11]));
        assert_eq!(try_all(&[11, 1]), (Some(Ok(11)), vec![11]));
        assert_eq!(try_all(&[1, 2]), (Some(Err(2)), vec![1, 2]));
        assert_eq!(try_all(&[]), (None, vec![]));
    }

    /// Also what the log says: no other test may come to that line, as one without a subscriber would turn it off.
    #[test]
    fn no_more_than_so_many_keys_are_held_and_those_that_cannot_be_used_do_not_count() {
        let signer = Signer::new("k");
        let key = |number: usize| {
            let mut key = signer.public();
            key["kid"] = number.to_string().into();
            key
        };
        let log = crate::tests::Log::default();
        let _guard = tracing::subscriber::set_default(log.subscriber("info"));
        let said = || String::from_utf8(std::mem::take(&mut *log.0.lock().unwrap())).unwrap();
        let mut all = vec![json!("k"); 50];
        all.extend((0..MOST_KEYS).map(key));
        assert_eq!((set(&all).len(), &*said()), (MOST_KEYS, ""));
        all.extend((0..7).map(|more| key(MOST_KEYS + more)));
        let held = set(&all);
        assert_eq!((held.len(), held[0].id.as_deref(), held[99].id.as_deref()), (MOST_KEYS, Some("0"), Some("99")));
        let said = said();
        assert_eq!(said.lines().count(), 1, "{said}");
        assert!(said.contains("WARN") && said.contains("107") && said.contains("100"), "{said}");
    }

    #[test]
    fn each_algorithm_that_is_accepted_is_checked_with_its_own() {
        let mut signers = vec![Signer::new("256"), Signer::of("384", Algorithm::ES384, &rcgen::PKCS_ECDSA_P384_SHA384)];
        let rsa = Signer::rsa("rsa");
        signers.extend(RSA.map(|algorithm| Signer { algorithm, ..rsa.clone() }));
        let keys = set(&[signers[0].public(), signers[1].public(), rsa.public()]);
        for signer in &signers {
            let token = signer.sign(&claims());
            rules().check(&token, &keys, NOW).unwrap();
            // The same signature under another name of an algorithm.
            for other in &signers {
                let parts: Vec<_> = token.split('.').collect();
                let header = other.sign(&claims());
                let swapped = [header.split('.').next().unwrap(), parts[1], parts[2]].join(".");
                let taken = rules().check(&swapped, &keys, NOW).is_ok();
                assert_eq!(taken, signer.algorithm == other.algorithm, "{:?} {:?}", signer.algorithm, other.algorithm);
            }
        }
        let mut only = rsa.public();
        only["alg"] = "PS256".into();
        let only = set(&[only]);
        for signer in &signers[2..] {
            let taken = rules().check(&signer.sign(&claims()), &only, NOW).is_ok();
            assert_eq!(taken, signer.algorithm == Algorithm::PS256, "{:?}", signer.algorithm);
        }
    }

    #[test]
    fn a_key_that_cannot_sign_a_token_is_left_out_and_not_the_others() {
        let signer = Signer::new("k");
        let mut encrypts = signer.public();
        encrypts["use"] = "enc".into();
        let rsa = Signer::rsa("rsa").public();
        let (mut wraps, mut short, mut padded) = (rsa.clone(), rsa.clone(), rsa.clone());
        wraps["alg"] = "RSA-OAEP".into();
        short["n"] = rsa["n"].as_str().unwrap()[..340].into();
        // 84 bytes of zeros before 180 others.
        padded["n"] = ("A".repeat(112) + &rsa["n"].as_str().unwrap()[..240]).into();
        let odd = [
            encrypts,
            wraps,
            short,
            padded,
            json!({"kty": "oct", "k": "c2VjcmV0", "kid": "shared", "alg": "HS256"}),
            json!({"kty": "OKP", "crv": "Ed25519", "x": "AAAA"}),
            json!({"kty": "EC", "crv": "P-521", "x": "AAAA", "y": "AAAA"}),
            json!({"kty": "EC", "crv": "P-256", "x": "AAAA", "y": "AAAA"}),
            // Of 31 bytes and of 33, which are as many as two of 32.
            json!({"kty": "EC", "crv": "P-256", "x": "A".repeat(42), "y": "A".repeat(44)}),
            json!({"kty": "RSA", "n": "!", "e": "AQAB"}),
            json!({"kty": 1}),
            json!("k"),
        ];
        let kept = set(&[&odd[..], &[signer.public()]].concat());
        assert_eq!(kept.iter().map(|key| key.id.as_deref()).collect::<Vec<_>>(), [Some("k")]);
        assert!(set(&odd).is_empty() && set(&[]).is_empty());
        for no_set in [json!({}), json!([]), json!("SECRET"), json!({"keys": "SECRET"}), json!({"keys": null})] {
            let said = keys(no_set.to_string().as_bytes()).err().unwrap();
            assert!(!format!("{said:#}").contains("SECRET"), "{said:#}");
        }
    }

    #[test]
    fn the_name_is_of_the_first_claim_that_has_one() {
        let signer = Signer::new("k");
        let keys = set(&[signer.public()]);
        let name = |rules: &Rules, claims: &Json| rules.check(&signer.sign(claims), &keys, NOW).map(|(name, _)| name);
        let mut claims = with("sub", "Z-1");
        for (first, expected) in
            [(json!("Zo\u{eb}"), "zo\u{eb}"), (json!(""), "z-1"), (json!(" "), "z-1"), (json!(7), "z-1")]
        {
            claims["preferred_username"] = first;
            assert_eq!(name(&rules(), &claims).unwrap(), expected);
        }
        // The lower case of other letters may be a letter of another name: this one's, the sign of a unit, is a "k".
        for (first, expected) in [("MI\u{212a}E", "mi\u{212a}e"), ("ZO\u{cb}", "zo\u{cb}")] {
            claims["preferred_username"] = first.into();
            assert_eq!(name(&rules(), &claims).unwrap(), expected);
        }
        let only = Rules { names: vec!["login".into()], ..rules() };
        let said = why(only.check(&signer.sign(&claims), &keys, NOW));
        assert!(said.contains("OSTRO_OIDC_NAME_CLAIMS") && !said.contains("e-mail"), "{said}");
    }

    /// Where people set their own address, one that nobody verified would let them take another's name.
    #[test]
    fn an_email_names_a_caller_only_if_it_is_verified_or_need_not_be() {
        let signer = Signer::new("k");
        let keys = set(&[signer.public()]);
        let listed = |names: &[&str], unverified_email| Rules {
            names: names.iter().copied().map(str::to_owned).collect(),
            unverified_email,
            ..rules()
        };
        let check = |rules: &Rules, claims: &Json| rules.check(&signer.sign(claims), &keys, NOW).map(|(name, _)| name);
        let mut claims = with("email", "Zoe@Example.com");
        claims["sub"] = "z-1".into();
        let (both, alone) = (listed(&["email", "sub"], false), listed(&["email"], false));

        claims["email_verified"] = true.into();
        assert_eq!(check(&both, &claims).unwrap(), "zoe@example.com");
        assert_eq!(check(&alone, &claims).unwrap(), "zoe@example.com");
        // Of no address it says nothing about the setting.
        let mut without_one = claims.clone();
        without_one["email"] = "".into();
        without_one["email_verified"] = false.into();
        assert!(!why(alone.check(&signer.sign(&without_one), &keys, NOW)).contains("not verified"));

        for unverified in [Some(json!(false)), Some(json!("true")), Some(json!(1)), Some(json!(null)), None] {
            match unverified.clone() {
                Some(value) => claims["email_verified"] = value,
                None => drop(claims.as_object_mut().unwrap().remove("email_verified")),
            }
            assert_eq!(check(&both, &claims).unwrap(), "z-1", "{unverified:?}");
            let said = why(alone.check(&signer.sign(&claims), &keys, NOW));
            assert!(
                said.contains("OSTRO_OIDC_NAME_CLAIMS") && said.contains("e-mail address is not verified"),
                "{said}"
            );
            for names in [&["email", "sub"][..], &["email"]] {
                assert_eq!(check(&listed(names, true), &claims).unwrap(), "zoe@example.com", "{unverified:?}");
            }
        }
    }

    #[test]
    fn groups_are_a_list_or_one_at_a_path() {
        let signer = Signer::new("k");
        let keys = set(&[signer.public()]);
        let groups = |path: &str, claims: &Json| {
            let rules = Rules { groups: path.into(), ..rules() };
            rules.check(&signer.sign(claims), &keys, NOW).unwrap().1
        };
        for (value, expected) in [
            (json!(["data-eng", "/platform-admins"]), &["data-eng", "platform-admins"][..]),
            (json!("/data-eng"), &["data-eng"]),
            (json!(["/a/b", "//a", "", "/", 7, null, ["x"]]), &["a/b", "/a"]),
            (json!([]), &[]),
            (json!(""), &[]),
            (json!(null), &[]),
            (json!({"data-eng": true}), &[]),
        ] {
            assert_eq!(groups("groups", &with("groups", value.clone())), expected, "{value}");
        }
        assert_eq!(groups("groups", &without("groups")), [""; 0]);
        let nested = with("realm_access", json!({"roles": ["data-eng"]}));
        assert_eq!(groups("realm_access.roles", &nested), ["data-eng"]);
        for elsewhere in ["realm_access", "realm_access.roles.x", "realm_access.other", "other.roles"] {
            assert_eq!(groups(elsewhere, &nested), [""; 0], "{elsewhere}");
        }
        // The whole name of a claim comes first: some providers name theirs by a URL.
        let named = with("https://example.com/groups", json!(["data-eng"]));
        assert_eq!(groups("https://example.com/groups", &named), ["data-eng"]);
    }

    /// A provider without a network: what it answers now, and when it was asked.
    #[derive(Clone, Default)]
    struct Provider(Arc<Mutex<State>>);

    #[derive(Default)]
    struct State {
        keys: Option<Vec<Json>>,
        asked: Vec<Instant>,
    }

    impl Provider {
        /// What each answer takes.
        const TAKES: Duration = Duration::from_millis(500);

        fn has(&self, signers: &[&Signer]) {
            self.0.lock().unwrap().keys = Some(signers.iter().map(|signer| signer.public()).collect());
        }

        fn is_down(&self) {
            self.0.lock().unwrap().keys = None;
        }

        fn asked(&self) -> usize {
            self.0.lock().unwrap().asked.len()
        }

        fn oidc(&self) -> Oidc {
            let provider = self.clone();
            Oidc::new(rules(), move || {
                provider.0.lock().unwrap().asked.push(Instant::now());
                let provider = provider.clone();
                async move {
                    sleep(Self::TAKES).await;
                    let keys = provider.0.lock().unwrap().keys.clone();
                    Ok(set(&keys.context("down")?))
                }
            })
        }
    }

    /// Of now, as [`Oidc::caller`] reads the clock.
    fn token(signer: &Signer) -> String {
        signer.sign(&with("exp", now() + 300.0))
    }

    async fn said(oidc: &Oidc, token: &str) -> String {
        match oidc.caller(token.as_bytes()).await {
            Ok((name, _)) => name,
            Err(refused) => {
                assert_eq!(refused.code(), tonic::Code::Unauthenticated);
                refused.message().to_owned()
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_key_that_is_not_held_is_fetched_once_a_minute_at_most() {
        let (first, second, third) = (Signer::new("1"), Signer::new("2"), Signer::new("3"));
        let provider = Provider::default();
        provider.has(&[&first]);
        let oidc = provider.oidc();
        sleep(2 * Provider::TAKES).await;
        assert_eq!((&*said(&oidc, &token(&first)).await, provider.asked()), ("zo\u{eb}", 1));

        // Many who come with the new key at once are all let in by one fetch.
        provider.has(&[&first, &second]);
        let new = token(&second);
        let (a, b, c) = tokio::join!(said(&oidc, &new), said(&oidc, &new), said(&oidc, &new));
        assert_eq!(([&*a, &b, &c], provider.asked()), (["zo\u{eb}"; 3], 2));

        provider.has(&[&first, &second, &third]);
        for _ in 0..50 {
            assert!(said(&oidc, &token(&third)).await.contains("key"));
            sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(provider.asked(), 2);
        sleep(Duration::from_secs(10)).await;
        assert_eq!((&*said(&oidc, &token(&third)).await, provider.asked()), ("zo\u{eb}", 3));

        // One that fails leaves the keys that are held, and counts.
        provider.is_down();
        sleep(AGAIN).await;
        let unknown = token(&Signer::new("4"));
        assert!(said(&oidc, &unknown).await.contains("key"));
        assert!(said(&oidc, &unknown).await.contains("key"));
        assert_eq!((&*said(&oidc, &token(&first)).await, provider.asked()), ("zo\u{eb}", 4));
    }

    #[tokio::test(start_paused = true)]
    async fn keys_are_fetched_every_ten_minutes_and_those_that_are_gone_no_longer_count() {
        let (first, second) = (Signer::new("1"), Signer::new("2"));
        let provider = Provider::default();
        provider.has(&[&first]);
        let oidc = provider.oidc();
        sleep(EVERY / 2).await;
        provider.has(&[&second]);
        assert_eq!((&*said(&oidc, &token(&first)).await, provider.asked()), ("zo\u{eb}", 1));
        sleep(EVERY / 2 + 4 * Provider::TAKES).await;
        assert_eq!((&*said(&oidc, &token(&second)).await, provider.asked()), ("zo\u{eb}", 2));
        assert!(said(&oidc, &token(&first)).await.contains("key"));
        // Nobody asks any more.
        drop(oidc);
        sleep(Duration::from_secs(1)).await;
        assert_eq!(tokio::runtime::Handle::current().metrics().num_alive_tasks(), 0);
    }

    /// As when a key was stolen and the provider has no other yet. Also what the log says: no other test may come to that
    /// line, as one without a subscriber would turn it off.
    #[tokio::test(start_paused = true)]
    async fn a_provider_that_takes_its_keys_back_is_obeyed() {
        const NONE: &str = "the sign-in provider's keys are not available";
        let signer = Signer::new("k");
        let provider = Provider::default();
        let log = crate::tests::Log::default();
        let _guard = tracing::subscriber::set_default(log.subscriber("info"));
        provider.has(&[&signer]);
        let oidc = provider.oidc();
        sleep(2 * Provider::TAKES).await;
        assert_eq!(said(&oidc, &token(&signer)).await, "zo\u{eb}");
        provider.has(&[]);
        sleep(EVERY + Provider::TAKES).await;
        assert_eq!((&*said(&oidc, &token(&signer)).await, provider.asked()), (NONE, 2));
        let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let warned = logged.lines().find(|line| line.contains("WARN")).unwrap();
        assert!(warned.contains("until it publishes a key that can be used"), "{warned}");
        // Asked again soon. No answer does not bring the old ones back, and a key does.
        provider.is_down();
        sleep(Duration::from_secs(5)).await;
        assert!(provider.asked() >= 4, "{}", provider.asked());
        assert_eq!(said(&oidc, &token(&signer)).await, NONE);
        provider.has(&[&signer]);
        sleep(AGAIN).await;
        assert_eq!(said(&oidc, &token(&signer)).await, "zo\u{eb}");
    }

    #[tokio::test]
    async fn what_discovery_says_is_held_to_the_settings() {
        let (said, key) = (Arc::new(Mutex::new(Json::Null)), Signer::new("k").public());
        let url = crate::tests::service({
            let said = said.clone();
            move |request| {
                let discovery = said.lock().unwrap().to_string();
                let keys = json!({"keys": [key]}).to_string();
                let asked = request.starts_with("GET /.well-known/openid-configuration ");
                async move { (200, if asked { discovery } else { keys }) }
            }
        })
        .await;
        let fetch = async |answer: Json, plain: bool| {
            *said.lock().unwrap() = answer;
            let http = Client::new(None).unwrap();
            let provider = super::Provider { http, issuer: url.clone(), keys: None, plain };
            provider.keys().await.map(|keys| keys.len()).map_err(|error| format!("{error:#}"))
        };
        let good = json!({"issuer": url, "jwks_uri": format!("{url}/keys")});
        assert_eq!(fetch(good.clone(), true).await, Ok(1));
        // Whoever can alter the answer with the keys can sign tokens, however they were found.
        let refused = fetch(good.clone(), false).await.unwrap_err();
        assert!(refused.contains("jwks_uri is not encrypted") && refused.contains(PLAIN), "{refused}");
        let mut other = good;
        other["issuer"] = "x".repeat(100_000).into();
        let refused = fetch(other, true).await.unwrap_err();
        assert!(refused.contains("OSTRO_OIDC_ISSUER") && refused.contains(&url), "{refused}");
        assert_eq!(refused.matches('x').count(), 200);
        for odd in [json!({}), json!("SECRET"), json!({"issuer": url, "jwks_uri": ["SECRET"]})] {
            let refused = fetch(odd, true).await.unwrap_err();
            assert!(refused.contains("discovery") && !refused.contains("SECRET"), "{refused}");
        }
    }

    /// A provider of the code flow: where it is, what it says of itself, and what it was sent. It answers each code so.
    async fn code_flow(status: u16, answer: &'static str) -> (String, Arc<Mutex<Json>>, Arc<Mutex<Vec<String>>>) {
        let (said, asked) = (Arc::new(Mutex::new(Json::Null)), Arc::new(Mutex::new(vec![])));
        let url = crate::tests::service({
            let (said, asked) = (said.clone(), asked.clone());
            move |request| {
                let discovery = request.starts_with("GET /.well-known/");
                let answered =
                    if discovery { (200, said.lock().unwrap().to_string()) } else { (status, answer.to_owned()) };
                asked.lock().unwrap().push(request);
                async move { answered }
            }
        })
        .await;
        *said.lock().unwrap() = json!({
            "issuer": url, "jwks_uri": format!("{url}/keys"), "authorization_endpoint": "http://sso.example.com/auth?a=b",
            "token_endpoint": format!("{url}/token"),
        });
        (url, said, asked)
    }

    /// The client of these settings at the provider at `url`, whose keys are elsewhere, so that nothing but the sign-in
    /// asks it anything.
    async fn web(url: &str, more: &[(&str, &str)]) -> Web {
        let usual = [
            ("OSTRO_OIDC_ISSUER", url),
            ("OSTRO_OIDC_JWKS_URL", "http://127.0.0.1:1/keys"),
            ("OSTRO_OIDC_INSECURE_HTTP", "yes"),
            ("OSTRO_OIDC_CLIENTS", "mobile"),
            ("OSTRO_OIDC_CLIENT_ID", "con sole"),
        ];
        let settings = [&usual, more].concat();
        let get = |name: &str| settings.iter().rfind(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned());
        *Oidc::from(get, Client::new(None).unwrap()).await.unwrap().web.unwrap()
    }

    const BACK: &str = "https://ostro.example.com/auth/callback";

    #[tokio::test]
    async fn the_client_says_who_it_is_as_the_provider_wants_it() {
        let file = crate::tests::Secret::new("client", b"s%+:/&=x\n");
        let secret = [("OSTRO_OIDC_CLIENT_SECRET_FILE", file.path())];
        // `con+sole:s%25%2B%3A%2F%26%3Dx`, each part as in a form.
        let basic = Some("authorization: Basic Y29uK3NvbGU6cyUyNSUyQiUzQSUyRiUyNiUzRHg=");
        let always = "grant_type=authorization_code&code=c%2F1&redirect_uri=https%3A%2F%2Fostro.example.com%2Fauth%2F\
                      callback&code_verifier=v";
        let post = format!("{always}&client_id=con+sole&client_secret=s%25%2B%3A%2F%26%3Dx");
        for (methods, secret, header, body) in [
            (json!(null), &secret[..], basic, always),
            (json!(["client_secret_post", "client_secret_basic"]), &secret, basic, always),
            (json!(["client_secret_post"]), &secret, None, &*post),
            (json!(["client_secret_basic"]), &[], None, &format!("{always}&client_id=con+sole")),
        ] {
            let (url, said, asked) = code_flow(200, r#"{"id_token": "a.b.c"}"#).await;
            said.lock().unwrap()["token_endpoint_auth_methods_supported"] = methods.clone();
            assert_eq!(web(&url, secret).await.exchange(BACK, "c/1", "v").await.unwrap(), "a.b.c");
            let sent = asked.lock().unwrap().pop().unwrap();
            let (head, sent) = sent.split_once("\r\n\r\n").unwrap();
            assert!(head.starts_with("POST /token "), "{head}");
            assert_eq!(head.lines().find(|line| line.starts_with("authorization")), header, "{methods}");
            assert_eq!(sent, body, "{methods}");
        }
    }

    #[tokio::test]
    async fn the_browser_is_sent_where_discovery_says_or_the_settings() {
        let (url, said, asked) = code_flow(200, "").await;
        let asks = |scope| {
            format!(
                "response_type=code&client_id=con+sole&redirect_uri=https%3A%2F%2Fostro.example.com%2Fauth%2Fcallback&\
                 scope={scope}&state=s&nonce=n&code_challenge=c&code_challenge_method=S256"
            )
        };
        let usual = asks("openid+profile+email");
        let web_here = web(&url, &[]).await;
        for _ in 0..2 {
            let to = web_here.begin(BACK, "s", "n", "c").await.unwrap();
            assert_eq!(to, format!("http://sso.example.com/auth?a=b&{usual}"));
        }
        assert_eq!(asked.lock().unwrap().len(), 1, "it is remembered");

        let (to_auth, to_token) = (
            ("OSTRO_OIDC_AUTH_URL", "https://login.example.com/auth"),
            ("OSTRO_OIDC_TOKEN_URL", "http://127.0.0.1:1/t"),
        );
        for (scopes, sent) in
            [("groups  email", "openid+groups+email"), ("email openid", "email+openid"), ("", "openid")]
        {
            let both = web(&url, &[to_auth, to_token, ("OSTRO_OIDC_SCOPES", scopes)]).await;
            let to = both.begin(BACK, "s", "n", "c").await.unwrap();
            assert_eq!(to, format!("https://login.example.com/auth?{}", asks(sent)));
        }
        assert_eq!(asked.lock().unwrap().len(), 1, "both are in the settings");
        let one = web(&url, &[to_auth]).await;
        assert_eq!(one.endpoints().await.unwrap().token, format!("{url}/token"));

        // What is no address, or whoever is on the way could read a code and the secret.
        for (name, wrong) in [
            ("authorization_endpoint", json!(null)),
            ("authorization_endpoint", json!("javascript:SECRET")),
            ("token_endpoint", json!("SECRET")),
            ("token_endpoint", json!(["SECRET"])),
            ("issuer", json!("https://other.example.com")),
        ] {
            let before = said.lock().unwrap().clone();
            said.lock().unwrap()[name] = wrong.clone();
            let (web, asked_before) = (web(&url, &[]).await, asked.lock().unwrap().len());
            for _ in 0..2 {
                let why = format!("{:#}", web.begin(BACK, "s", "n", "c").await.unwrap_err());
                assert!(why.contains(if name == "issuer" { "OSTRO_OIDC_ISSUER" } else { name }), "{wrong}: {why}");
                assert!(!why.contains("SECRET"), "{why}");
            }
            assert_eq!(asked.lock().unwrap().len(), asked_before + 1, "a failure is remembered for a moment");
            *said.lock().unwrap() = before;
        }
        let provider =
            super::Provider { http: Client::new(None).unwrap(), issuer: url.clone(), keys: None, plain: false };
        let strict = Web { provider: provider.into(), ..web(&url, &[]).await };
        let why = format!("{:#}", strict.begin(BACK, "s", "n", "c").await.unwrap_err());
        assert!(why.contains("authorization_endpoint is not encrypted") && why.contains(PLAIN), "{why}");
    }

    #[tokio::test]
    async fn an_answer_without_an_id_token_signs_nobody_in_and_is_not_repeated() {
        for (status, answer, why) in [
            (400, r#"{"error": "invalid_grant", "error_description": "SECRET"}"#, "answered 400 (invalid_grant)"),
            (401, r#"{"error": "SECRET"}"#, "answered 401"),
            (302, "SECRET", "answered 302"),
            (200, "SECRET", "no ID token"),
            (200, r#"{"access_token": "SECRET"}"#, "no ID token"),
            (200, r#"{"id_token": ["SECRET"]}"#, "no ID token"),
        ] {
            let (url, ..) = code_flow(status, answer).await;
            let Err(NotSignedIn::Refused(said)) = web(&url, &[]).await.exchange(BACK, "c", "v").await else { panic!() };
            assert!(said.contains(why) && !said.contains("SECRET"), "{said}");
        }
        let (url, ..) = code_flow(503, "SECRET").await;
        let web = web(&url, &[]).await;
        let silent = async || match web.exchange(BACK, "c", "v").await {
            Err(NotSignedIn::Silent(why)) => format!("{why:#}"),
            other => panic!("{other:?}"),
        };
        assert!(silent().await.contains("answered 503"));
        // Anybody can begin sign-ins, and each code that is exchanged has a connection.
        let _all = web.places.try_acquire_many(64).unwrap();
        assert!(silent().await.contains("64"));
    }

    #[tokio::test(start_paused = true)]
    async fn without_keys_nobody_is_let_in_and_the_provider_is_asked_ever_less_often() {
        let signer = Signer::new("k");
        let provider = Provider::default();
        let oidc = provider.oidc();
        for _ in 0..300 {
            assert_eq!(said(&oidc, &token(&signer)).await, "the sign-in provider's keys are not available");
            sleep(Duration::from_secs(1)).await;
        }
        let asked = provider.0.lock().unwrap().asked.clone();
        let pauses: Vec<_> = asked.windows(2).map(|two| (two[1] - two[0] - Provider::TAKES).as_secs()).collect();
        assert_eq!(pauses, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
        provider.has(&[&signer]);
        sleep(AGAIN + 2 * Provider::TAKES).await;
        assert_eq!(said(&oidc, &token(&signer)).await, "zo\u{eb}");
    }

    /// The settings, of which these are in place of the ones that work, or none in place of one that is empty here.
    async fn settings(changed: &[(&str, &str)]) -> Result<Rules, String> {
        let get = |name: &str| {
            let changed = changed.iter().find(|(known, _)| *known == name).map(|(_, value)| *value);
            let usual = match name {
                "OSTRO_OIDC_ISSUER" => Some(ISSUER),
                "OSTRO_OIDC_CLIENTS" => Some("console"),
                _ => None,
            };
            changed.or(usual).filter(|value| *value != "UNSET").map(str::to_owned)
        };
        let oidc = Oidc::from(get, Client::new(None).unwrap().within(Duration::from_millis(1))).await;
        oidc.map(|oidc| oidc.rules.clone()).map_err(|error| format!("{error:#}"))
    }

    #[tokio::test]
    async fn settings_that_are_wrong_stop_the_start() {
        let rules = settings(&[]).await.unwrap();
        assert_eq!((&*rules.groups, rules.leeway), ("groups", 60.0));
        assert_eq!(
            (&rules.names[..], rules.unverified_email),
            (&["preferred_username".into(), "sub".into()][..], false)
        );
        for (value, lifted) in [("yes", true), ("", false), ("true", false), ("YES", false)] {
            let rules = settings(&[("OSTRO_OIDC_UNVERIFIED_EMAIL", value)]).await.unwrap();
            assert_eq!(rules.unverified_email, lifted, "{value:?}");
        }
        assert_eq!((rules.audiences.len(), &rules.clients[..]), (0, &["console".to_owned()][..]));
        let rules = settings(&[("OSTRO_OIDC_AUDIENCES", " a, b ,"), ("OSTRO_OIDC_LEEWAY_S", "0")]).await.unwrap();
        assert_eq!((&rules.audiences[..], rules.leeway), (&["a".to_owned(), "b".to_owned()][..], 0.0));

        assert_eq!(settings(&[("OSTRO_OIDC_LEEWAY_S", "600")]).await.unwrap().leeway, 600.0);

        let neither = settings(&[("OSTRO_OIDC_CLIENTS", "UNSET")]).await.err().unwrap();
        assert!(neither.contains("OSTRO_OIDC_AUDIENCES") && neither.contains("OSTRO_OIDC_CLIENTS"), "{neither}");
        for (name, wrong) in [
            ("OSTRO_OIDC_ISSUER", "UNSET"),
            ("OSTRO_OIDC_ISSUER", ""),
            ("OSTRO_OIDC_ISSUER", "sso.example.com"),
            ("OSTRO_OIDC_ISSUER", "http://sso.example.com"),
            ("OSTRO_OIDC_JWKS_URL", ""),
            ("OSTRO_OIDC_JWKS_URL", "http://sso.example.com/keys"),
            // Set to nothing, one of two would leave the other check alone without a word.
            ("OSTRO_OIDC_AUDIENCES", ""),
            ("OSTRO_OIDC_CLIENTS", " , "),
            ("OSTRO_OIDC_NAME_CLAIMS", ""),
            ("OSTRO_OIDC_GROUPS_CLAIM", ""),
            ("OSTRO_OIDC_LEEWAY_S", ""),
            ("OSTRO_OIDC_LEEWAY_S", "-1"),
            ("OSTRO_OIDC_LEEWAY_S", "1m"),
            ("OSTRO_OIDC_LEEWAY_S", "601"),
            ("OSTRO_OIDC_LEEWAY_S", "60000"),
            ("OSTRO_OIDC_CLIENT_ID", ""),
            ("OSTRO_OIDC_CLIENT_ID", " "),
        ] {
            let said = settings(&[(name, wrong)]).await.err().unwrap_or_else(|| panic!("{name}={wrong}"));
            assert!(said.contains(name), "{name}={wrong}: {said}");
            assert_eq!(said.contains("can sign tokens"), wrong.starts_with("http://"), "{said}");
        }
        // Of the client that signs people in.
        for (name, wrong) in [
            ("OSTRO_OIDC_AUTH_URL", "http://sso.example.com/auth"),
            ("OSTRO_OIDC_TOKEN_URL", "http://sso.example.com/token"),
            ("OSTRO_OIDC_TOKEN_URL", ""),
            ("OSTRO_OIDC_CLIENT_SECRET_FILE", "/nowhere/HIDDEN"),
            ("OSTRO_OIDC_CLIENT_SECRET_FILE", ""),
            ("OSTRO_OIDC_CLIENT_SECRET_FILE", "/dev/null"),
        ] {
            let said = settings(&[("OSTRO_OIDC_CLIENT_ID", "console"), (name, wrong)]).await.err().unwrap();
            assert!(said.contains(name) && !said.contains("HIDDEN"), "{name}={wrong}: {said}");
        }
        for plain in [("OSTRO_OIDC_ISSUER", "http://127.0.0.1:1"), ("OSTRO_OIDC_JWKS_URL", "http://127.0.0.1:1/keys")] {
            settings(&[plain, ("OSTRO_OIDC_INSECURE_HTTP", "yes")]).await.unwrap();
            assert!(settings(&[plain, ("OSTRO_OIDC_INSECURE_HTTP", "true")]).await.is_err());
        }
    }
}
