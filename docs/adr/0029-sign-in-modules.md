# 0029. Sign-in modules

Status: accepted, 2026-12-31. Amends 0028, where a token of the file was the only way to be known.
Amended by 0031, which says what a caller may do.

With 0028 a caller is known by a token that somebody wrote into a file. That suits agents, servers and automation. It
does not suit people: a company has a place where they sign in already, and expects a program to take its word. Which
place that is differs from one to the next.

## Decision

**`OSTRO_AUTH` chooses who else says whose a token is:** `none`, the default, `oidc` or `webhook`. The file of
`OSTRO_TOKENS` is looked at first in each mode, so what has a token there goes on as before and is not sent anywhere.
Only a token that the file does not have goes to the module. With `none` and no file, nobody is asked, as before. Any
other word, an empty one too, stops the start.

`oidc` and `webhook` count as a file of tokens does for the rest of 0028: every call needs a caller, a server may listen
beyond loopback, and `OSTRO_NO_AUTH=yes` beside them stops the start.

**The servers still need tokens of the file.** A standby passes a person's change on with its own token, and only the
file can say that a token is a server's. A caller from a module is marked with the word `oidc` or `webhook`, and the
leader hears of the person with that word. A group whose name begins with `system:` is left out if it comes from a
module, so nobody outside can make a server of a person. A server that starts with a module and without the file warns
of it: no standby can then pass a change on, no agent can attach (0031), and the webhook's service is sent the tokens of
servers and agents.

**A name from a module is one that a reader sees whole.** It ends in logs, on pages and in what gives rights. A caller
is refused if the name is blank, begins or ends with white space, is longer than 256 bytes, or has a control character
or one that takes no room or turns the direction of the text (U+200B to U+200F, U+202A to U+202E, U+2060 to U+2069,
U+FEFF). A caller with more than 256 groups is refused too. A group with a name that would be refused is left out alone.
The log says once for each caller how many groups were left out, and not which.

**A name is unique only together with how it was proven.** Nothing keeps a person at a provider from having the name of
an automation in the file. So a right goes to a group, or to a name with its proof, and never to a name alone.

Settings of a module that is not chosen do nothing, and a server that starts with some says which.

### `oidc`: a token that a provider signed

| Setting | What it says |
| --- | --- |
| `OSTRO_OIDC_ISSUER` | Required. The `iss` of a token, compared as text, for example `https://sso.example.com/realms/main`. Discovery is asked under it, at `/.well-known/openid-configuration`. |
| `OSTRO_OIDC_JWKS_URL` | Where the keys are. Discovery is then not asked: for a provider that has none, or that the servers reach at another address than its tokens name. |
| `OSTRO_OIDC_AUDIENCES` | Names separated by commas. The token's `aud`, a string or a list, must have one of them. |
| `OSTRO_OIDC_CLIENTS` | Names separated by commas. The token's `azp` must be one of them, for example `console`. |
| `OSTRO_OIDC_NAME_CLAIMS` | `preferred_username,sub`. The first that is a string with something in it names the caller, its ASCII letters in lower case. `email` may be listed, and counts only in a token whose `email_verified` is `true`. |
| `OSTRO_OIDC_UNVERIFIED_EMAIL` | `yes` lets `email` name a caller without that, for a provider that does not send `email_verified` although it controls every address. |
| `OSTRO_OIDC_GROUPS_CLAIM` | `groups`. A claim, or a path to one, as `realm_access.roles`. A list or one string; a leading `/` is left out. |
| `OSTRO_OIDC_LEEWAY_S` | `60`, and `600` at most. How far the clocks may differ, for `exp` and `nbf`. |
| `OSTRO_OIDC_INSECURE_HTTP` | `yes` allows `http://` for the issuer and the keys, for a provider on one's own machine. |

- **At least one of audiences and clients is required, and with both a token must pass both.** A provider signs tokens
  for every application of a company. Without this check, a token that somebody gave to any of them would sign that
  person in here, for whoever runs that application. `aud` is the claim made for it. Many providers put another
  application's name there and say in `azp` whom they gave the token to, so a deployment can go by that alone. Prefer
  audiences where the provider sets them: `azp` says who asked for a token and not whom it is for, so with clients alone
  a token that `console` got for another service is good here, and that service can present it. A list that is set and
  has no name in it stops the start: it is likely a template that came out empty, and would leave out a check without a
  word.
- **The kind of a token is not checked.** An ID token that passes is taken like an access token.
- **What is accepted is RS256, RS384, RS512, PS256, PS384, PS512, ES256 and ES384.** The key's type says which of them
  it is for, and the provider's `alg` for the key narrows that. A token cannot choose: it is refused with `none`, and
  with a symmetric algorithm, for which the public key would be the secret. RSA keys under 2048 bits are left out. If
  the provider has several keys with the name that a token gives, each that is for its algorithm is tried, up to the
  first that fits.
- **Only ASCII letters are put in lower case.** The lower case of another letter can be a letter of somebody else's
  name: that of the sign for kelvin, U+212A, is `k`.
- **The issuer is compared before the signature,** so a token of another provider is refused with that reason and causes
  no fetch. Then come the signature, `exp`, which is required, `nbf`, `aud`, `azp` and the name. A refusal says which
  one failed, and never what the token had there. Nothing but the name and the groups is kept.
- **An address that nobody verified names nobody.** At a provider where people set their own address, one could enter
  another's and would come in under that name. So `email` is not among the claims for the name unless a deployment lists
  it, and then it is passed over for the next one, unless the token has `"email_verified": true`, the value and not a
  string of that word. If none is left the token is refused, and told when that was the reason. A company's own provider
  may leave `email_verified` out although nobody but the company sets an address; `OSTRO_OIDC_UNVERIFIED_EMAIL=yes` is
  for that one.
- **Keys are fetched at the start, every ten minutes, and when a token names one that is not held.** Anybody can write
  such a token, so that is done once a minute at most. All who come with a new key at once wait for one fetch. A fetch
  fails if there is no answer, one with a status other than 200, or one that is no set of keys. Then the keys that are
  held still count, and the next try comes after 1 s, then 2 s, up to a minute. A server starts without its provider:
  until the keys are there, a token that is not of the file is refused, and the log says why.
- **A set of keys takes the place of the one before, also when no key in it can be used.** That is the provider's word:
  it may have taken a stolen key back and have no other yet. Nobody signs in then, the log says so, and the next look
  comes as soon as after a fetch that failed.
- **At most 100 keys are held,** the first of the set that can be used, and the log says so if there are more. Anybody
  can send a token for which each key with one name is tried.
- **The issuer that discovery names must be the one of the setting,** or the keys are not taken: every token would be
  refused for it, and this way the log says what is wrong.
- **Plain HTTP stops the start** for the issuer and for the keys: whoever can alter that answer can sign tokens. If
  discovery points to keys over plain HTTP, they are not fetched, and the log says why.

**There is one provider.** A second one needs a list of them, each with settings of its own; until then a webhook can
check the tokens of several.

### `webhook`: another service says whose a token is

For any other sign-in, and the way to add one: it is a call to a service, and no code is loaded into a server. The
contract is all of this section.

The server sends a `POST` to the URL in `OSTRO_AUTH_WEBHOOK`, with the token that a caller presented:

```http
POST /whose HTTP/1.1
host: sign-in.example.com
authorization: Bearer THE-SERVERS-OWN-TOKEN
content-type: application/json

{"token": "THE-CALLERS-TOKEN"}
```

`authorization` is there if `OSTRO_AUTH_WEBHOOK_TOKEN_FILE` names a file, whose text without the space around it is the
token. It is read for each question, so it can be replaced while the server runs. The service answers with the status
200 and one of these, for a token that is somebody's and for one that is nobody's:

```json
{"authenticated": true, "name": "zoe", "groups": ["data-eng"], "expires_s": 60}
```

```json
{"authenticated": false}
```

- `name` is a string, taken as it is, and `groups` a list of strings, which may be empty. Both are required with `true`.
  They are held to what is said of names above, and a leading `/` of a group stays. Other fields are ignored.
- `expires_s`, a whole number from 0, is for how many seconds the server may go by this answer without asking again.
  More than 300 counts as 300. The time runs from when the question was sent. Without it the server asks for each call.
  A withdrawn token is good for up to that long.
- A `false` counts for 5 seconds, and so does a name or a number of groups that is not taken, whatever its `expires_s`.
  Of two answers for one token the one that comes last counts.
- Every other answer is a failure: another status, a redirect too, what is not a JSON object of this form, more than 1
  MiB, or none within 3 seconds, the connection included. The call is then refused as `UNAVAILABLE` with "the sign-in
  service did not answer", and the log has the reason. Nobody is let in on a guess. An answer that still counts is not
  asked for again, so it outlasts a failure.
- **At most 64 questions of a server are open at once.** Anybody can make up tokens, and each question has a connection:
  without a bound a flood of them would leave the server without connections, and reach the service whole. A call waits
  for its turn within the same 3 seconds, and is then refused as one without an answer, though the log says that it is
  for want of a place. When its turn comes it takes the answer that another call with the same token has got meanwhile,
  if that still counts. Calls that come at once with one token ask 64 times at most when the service says for how long
  its answer counts; without `expires_s` nothing is remembered, and each call asks.
- The service is asked over `https://`, or over `http://` with `OSTRO_AUTH_WEBHOOK_INSECURE_HTTP=yes`: whoever is on the
  way reads the tokens, and can say whose they are.

Each server remembers at most 10,000 answers that name somebody and, apart from them, 10,000 that name nobody, so
made-up tokens push out nobody who is known. The one that came first goes for a new one. They are kept by the SHA-256 of
the token, not by the token.

### An HTTP client of the workspace's own

Both modules ask something over HTTPS, and there was no client for it: `crates/blob` speaks plain HTTP to one store.
`crates/http` is a small one over `hyper` and `rustls`. It has a deadline for the whole exchange, a limit on the answer,
follows no redirect, and makes a connection for each request. That is simple, and costs a TLS handshake for each call
when a webhook's service gives no `expires_s`. It trusts the system's certificate authorities and, besides them, those
in the PEM file of `OSTRO_CA_FILE`, for a provider behind a company's own. That setting is one for all HTTPS requests of
a server. A file that is not there, is not PEM or has no certificate stops the start. A system without any is no error,
but the log has their number at the start, and a warning if there are none and no such file. The variables
`SSL_CERT_FILE` and `SSL_CERT_DIR`, which the library reads, replace the system's. No setting leaves a certificate
unchecked, and none is to be added.

The ciphers of TLS are those of `ring`. The TLS library, `rustls`, marks them as deprecated since 0.23.48 and gives one
reason, that they have nothing post-quantum. The ones that it prefers are of `aws-lc`, whose licence is not on the list
of 0001. What that means today: connections are encrypted as before, and whoever records the traffic now may read it
when machines exist that break the key exchange. The choice changes when `ring` gets a post-quantum key exchange, when
`rustls` drops `ring`, when another provider under a licence of the list is ready, or when the owner puts that licence
on the list. It is made in one function of `crates/http`. For the signatures of tokens `jsonwebtoken` has the choice
between `aws-lc` and RustCrypto, so it is RustCrypto.

## What this costs

- **A token of a provider is good until it expires.** Nothing asks the provider whether it withdrew one. Its lifetime is
  the bound, plus the leeway.
- **While the provider cannot be reached, the keys that are held have no age limit.** Sign-in outlasts its failure that
  way, and so does a key that it took back in the meantime.
- **Anybody can use up the one fetch of a minute** with a made-up name of a key. One who comes with a key that is really
  new then waits for up to a minute.
- **A key that is replaced and keeps its name is seen late.** A bad signature asks for no fetch, as anybody can write
  one. So if a provider puts a new key under the old `kid`, or has a single key without a `kid` and replaces it, tokens
  of the new key are refused until the next fetch of the schedule, for up to ten minutes. The same holds the other way
  round: the old key counts until then.
- **A name is worth what the provider makes of it.** Where people may change their own `preferred_username`, one can
  take a name that another had. `sub` is the claim that they cannot choose, so list that one alone there.
- **The service of a webhook sees every token that the file does not have,** a mistyped one and one that was taken out
  of the file among them. It can say of anybody that they are anybody. Trust it as you trust the file.
- **A flood of made-up tokens takes the 64 places,** and people whose answer is not remembered are then refused as if
  the service were down. Callers of the file and those who are remembered are not touched.
- **A call may wait:** up to 3 s for a webhook. If its token names a key that is not held, it waits for a fetch, which
  is one request, or two with discovery, of up to 10 s each, and first for the end of one that is under way.
- **The groups travel with a change** that a standby passes on, and a token with each call. Over HTTP/2 a server takes
  16 KiB of headers in all, by the source of the library and not measured, so a person with many groups or long ones can
  be refused there.
- **The clocks matter.** A server whose clock is off by more than the leeway refuses good tokens or takes expired ones.
- **45 more crates** are built into a server, most of them for signatures.

## Not done

- The browser's sign-in: the console's page still sends no token. Until then a person signs in by presenting one that
  they got elsewhere, as `OSTRO_TOKEN` of the command line.
- Several providers side by side.
- Groups that only the provider's userinfo endpoint has.
- Certificates that a client presents, here or to the service of a webhook.
- Requests through a proxy: the servers must reach the provider or the service themselves.
- TLS on the servers' own ports, as in 0028, and roles, which 0031 adds.

## Checked by

The unit tests of `crates/server/src/oidc.rs`: each check of a token and each algorithm, with keys that the test makes,
which keys are taken, the names and groups, when keys are fetched, and what discovery may say. Those of
`crates/server/src/webhook.rs`: what an answer may be, how long it counts, how many questions are open at once and how
long one may take, and those of `crates/server/src/outside.rs`: what is remembered. `crates/server/tests/identity.rs`
asks real servers with a provider and a service that the test starts: a signed and an expired token beside one of the
file, a new key, a person whose groups say that they are a server, a change at a standby's console that the leader hears
of with name, groups and proof, a service that refuses, fails and is gone, the settings that stop a start and those of
which it warns. The unit tests of `crates/server/src/identity.rs` have the names and groups that are taken from a
module. `crates/http/src/tests.rs` has the client against a TLS server with a certificate made in the test.
