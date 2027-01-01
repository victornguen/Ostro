//! Requests to services outside a cluster, over HTTP and HTTPS.
//!
//! There is no way to leave a certificate unchecked. No error repeats a URL or a header: either may hold a secret.

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::{BodyExt as _, Full, LengthLimitError, Limited};
use hyper::body::Bytes;
use hyper::client::conn::http1::handshake;
use hyper::header::{CONTENT_TYPE, HOST, HeaderName, HeaderValue};
use hyper::{HeaderMap, Method, Request, Uri};
use hyper_util::rt::TokioIo;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::{Error as PemError, PemObject as _};
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

/// How long a whole exchange may take, unless [`Client::within`] says otherwise.
const DEADLINE: Duration = Duration::from_secs(10);
/// The longest answer that is read, unless [`Client::at_most`] says otherwise.
const MOST: usize = 1024 * 1024;

/// Why there is no client, or no answer.
#[derive(Debug, thiserror::Error)]
pub enum Fault {
    /// Of the file of certificates.
    #[error("{0}")]
    Bundle(String),
    /// Nothing was sent.
    #[error("{0}")]
    Unsendable(&'static str),
    #[error("no whole answer within {0:?}")]
    Late(Duration),
    #[error("the answer is longer than {0} bytes")]
    TooLong(usize),
    #[error("no whole answer: {0}")]
    Broken(String),
}

/// What was answered, whatever its status.
pub struct Answer {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

/// Its status and sizes alone: what it holds may be secret.
impl fmt::Debug for Answer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut printed = formatter.debug_struct("Answer");
        printed.field("status", &self.status).field("headers", &self.headers.len());
        printed.field("body_bytes", &self.body.len()).finish()
    }
}

/// The certificate authorities that the system gave.
#[derive(Clone)]
pub struct SystemRoots {
    pub taken: usize,
    /// Why others could not be read.
    pub faults: Vec<String>,
}

/// Each request has a connection of its own.
#[derive(Clone)]
pub struct Client {
    tls: TlsConnector,
    system: SystemRoots,
    within: Duration,
    most: usize,
}

fn broken(error: impl fmt::Display) -> Fault {
    Fault::Broken(error.to_string())
}

/// What a URL names.
struct Target {
    tls: bool,
    /// Without the brackets of an IPv6 address.
    host: String,
    port: u16,
    /// The host and the port as the URL has them, for the header.
    authority: String,
    path: String,
}

fn target(url: &str) -> Result<Target, Fault> {
    let uri: Uri = url.parse().map_err(|_| Fault::Unsendable("it is not a URL"))?;
    let tls = match uri.scheme_str() {
        Some("https") => true,
        Some("http") => false,
        _ => return Err(Fault::Unsendable("it is not a URL that begins with https:// or http://")),
    };
    let authority = uri.authority().ok_or(Fault::Unsendable("the URL has no host"))?.as_str();
    if authority.contains('@') {
        return Err(Fault::Unsendable("the URL has a user in it, which would not be sent"));
    }
    let host = uri.host().filter(|host| !host.is_empty()).ok_or(Fault::Unsendable("the URL has no host"))?;
    let port = match uri.port_u16() {
        Some(port) => port,
        None if authority.len() > host.len() => return Err(Fault::Unsendable("the URL's port is not a number")),
        None if tls => 443,
        None => 80,
    };
    Ok(Target {
        tls,
        host: host.trim_matches(['[', ']']).to_owned(),
        port,
        authority: authority.to_owned(),
        path: uri.path_and_query().map_or("/", |path| path.as_str()).to_owned(),
    })
}

/// Whether requests to `url` are encrypted. An error if it is no URL that a [`Client`] can ask.
pub fn is_https(url: &str) -> Result<bool, Fault> {
    Ok(target(url)?.tls)
}

/// Named wherever it is used, as there is no default when another crate of the program brings a second one.
#[expect(deprecated, reason = "no post-quantum key exchange: what has one is under a licence that is not on the list")]
fn ciphers() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Adds every certificate of the PEM file at `path`.
fn trust(roots: &mut RootCertStore, path: &Path) -> Result<(), Fault> {
    let text = std::fs::read(path).map_err(|error| Fault::Bundle(error.to_string()))?;
    let mut held = 0;
    for certificate in CertificateDer::pem_slice_iter(&text) {
        let certificate =
            certificate.map_err(|error: PemError| Fault::Bundle(format!("the file is not PEM: {error}")))?;
        held += 1;
        let added = roots.add(certificate);
        added.map_err(|error| Fault::Bundle(format!("certificate {held} of the file: {error}")))?;
    }
    if held == 0 {
        return Err(Fault::Bundle("the file holds no certificate".into()));
    }
    Ok(())
}

impl Client {
    /// Trusts the roots of the system and every certificate in the PEM file `also`. A system may have no roots, as a
    /// small container has none: that is no error, and [`Client::system_roots`] tells.
    pub fn new(also: Option<&Path>) -> Result<Self, Fault> {
        let mut roots = RootCertStore::empty();
        let native = rustls_native_certs::load_native_certs();
        let (taken, _) = roots.add_parsable_certificates(native.certs);
        let system = SystemRoots { taken, faults: native.errors.iter().map(ToString::to_string).collect() };
        if let Some(path) = also {
            trust(&mut roots, path)?;
        }
        let config = ClientConfig::builder_with_provider(ciphers()).with_safe_default_protocol_versions();
        let config = config.map_err(broken)?.with_root_certificates(roots).with_no_client_auth();
        Ok(Self { tls: Arc::new(config).into(), system, within: DEADLINE, most: MOST })
    }

    pub fn system_roots(&self) -> &SystemRoots {
        &self.system
    }

    /// With this deadline for a whole exchange, from the lookup of the name to the end of the answer.
    #[must_use]
    pub fn within(self, within: Duration) -> Self {
        Self { within, ..self }
    }

    /// Reading at most this many bytes of an answer's body. A longer one is a [`Fault::TooLong`], and is not cut.
    #[must_use]
    pub fn at_most(self, most: usize) -> Self {
        Self { most, ..self }
    }

    /// A redirect is an answer like any other, and is not followed.
    pub async fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<Answer, Fault> {
        self.ask(Method::GET, url, headers, None).await
    }

    /// Like [`Client::get`], with `body` sent.
    pub async fn post_json(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        body: &serde_json::Value,
    ) -> Result<Answer, Fault> {
        self.ask(Method::POST, url, headers, Some(("application/json", body.to_string()))).await
    }

    /// Like [`Client::get`], with these fields sent as an HTML form sends them.
    pub async fn post_form(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        fields: &[(&str, &str)],
    ) -> Result<Answer, Fault> {
        let body = form_urlencoded::Serializer::new(String::new()).extend_pairs(fields).finish();
        self.ask(Method::POST, url, headers, Some(("application/x-www-form-urlencoded", body))).await
    }

    async fn ask(
        &self,
        method: Method,
        url: &str,
        headers: &[(&str, &str)],
        body: Option<(&str, String)>,
    ) -> Result<Answer, Fault> {
        let Target { tls, host, port, authority, path } = target(url)?;
        let mut request = Request::builder().method(method).uri(path).header(HOST, authority);
        if let Some((kind, _)) = &body {
            request = request.header(CONTENT_TYPE, *kind);
        }
        let body = body.map(|(_, body)| body).unwrap_or_default();
        for (name, value) in headers {
            const NO_HEADER: Fault = Fault::Unsendable("a header has what no header may have");
            let name: HeaderName = name.parse().map_err(|_| NO_HEADER)?;
            request = request.header(name, HeaderValue::from_str(value).map_err(|_| NO_HEADER)?);
        }
        let request = request.body(Full::new(Bytes::from(body))).map_err(broken)?;
        let exchange = async {
            let stream = TcpStream::connect((host.as_str(), port)).await.map_err(broken)?;
            if !tls {
                return self.exchange(stream, request).await;
            }
            let name = ServerName::try_from(host).map_err(|_| Fault::Unsendable("the URL's host is no name"))?;
            self.exchange(self.tls.connect(name, stream).await.map_err(broken)?, request).await
        };
        timeout(self.within, exchange).await.unwrap_or(Err(Fault::Late(self.within)))
    }

    async fn exchange(
        &self,
        stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
        request: Request<Full<Bytes>>,
    ) -> Result<Answer, Fault> {
        let (mut sender, connection) = handshake(TokioIo::new(stream)).await.map_err(broken)?;
        // Ends the connection when it is dropped, whatever that is in the middle of.
        let mut driving = JoinSet::new();
        driving.spawn(connection);
        let (parts, body) = sender.send_request(request).await.map_err(broken)?.into_parts();
        let body = Limited::new(body, self.most).collect().await;
        let body = body
            .map_err(|error| if error.is::<LengthLimitError>() { Fault::TooLong(self.most) } else { broken(error) })?;
        Ok(Answer { status: parts.status.as_u16(), headers: parts.headers, body: body.to_bytes().to_vec() })
    }
}

#[cfg(test)]
mod tests;
