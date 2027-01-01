# 0033. Sign-in in the browser

Status: accepted, 2027-01-01. Amends 0028 and 0029, where the console's page cannot say who uses it, and 0031, where
every call needs a known caller: `WhoAmI` does not.

With 0028 and 0029 each call needs a token in a header. The command line sends one. A person at the console has none at
hand, and the page would need a place to keep it.

## Decision

**The server signs the person in, and the browser gets a cookie that no script can read.** The console runs the code
flow of OpenID Connect with the provider of 0029, or takes a token of the file in a form. Either way the page holds no
token, neither the provider's nor ours: what a script of the page can read, a script that somebody smuggles into it can
send away. The page needs no library for it, and the client's secret stays on the server.

Nobody signs in at a console without `OSTRO_SESSION_KEY_FILE`. All of it is off by default.

| Setting | What it says |
| --- | --- |
| `OSTRO_SESSION_KEY_FILE` | A regular file of 32 bytes or more that signs the sessions. All servers need the same one. It is read at the start. |
| `OSTRO_SESSION_HOURS` | How long a session lasts, 1 to 168. The default is 8. It is not prolonged. |
| `OSTRO_CONSOLE_URL` | Required with the key. The console's address in a browser, for example `https://ostro.example.com`. |
| `OSTRO_CONSOLE_INSECURE_HTTP` | `yes` allows an `http://` address beyond this machine: whoever is on the way can then take a session. |
| `OSTRO_OIDC_CLIENT_ID` | The console's own client at the provider. With it people sign in there. Needs `OSTRO_AUTH=oidc` and the key. |
| `OSTRO_OIDC_CLIENT_SECRET_FILE` | A file of that client's secret. Without it the client is a public one. It is read for each sign-in. |
| `OSTRO_OIDC_SCOPES` | The scopes to ask for, separated by spaces. The default is `openid profile email`; `openid` is added if it is missing. |
| `OSTRO_OIDC_AUTH_URL`, `OSTRO_OIDC_TOKEN_URL` | The provider's two endpoints, instead of what discovery says. With both, discovery is not asked for a sign-in, so the client's secret goes in the header; see below. |

- The provider has to know `https://ostro.example.com/auth/callback` as an address to send people back to.
- The host of `OSTRO_CONSOLE_URL` must be one of `OSTRO_CONSOLE_HOSTS`, or the console would refuse the browser that
  comes back. It is checked at the start. A port that is the default (`:443`, `:80`) is left off the address, as a
  browser leaves it off what it sends, and the host is then listed without it.
- A wrong value stops the start. So does a client without the key. Settings that do nothing are warned of.

### The cookie

The session's cookie is `base64url(payload).base64url(HMAC-SHA256(key, payload))`. For somebody from the provider the
payload has the name, the groups, the proof `oidc`, and when the session began and ends. For a token of the file it has
the token's SHA-256 digest in place of name and groups.

- **No server keeps a session.** Each checks the signature with the key, so a person signs in at one server and the next
  one knows them, also when the first is gone.
- **What a provider said is frozen** until the session ends: a group that is taken away there counts here for up to
  `OSTRO_SESSION_HOURS`. **What the file says is not:** each request looks the digest up, name and groups are those of
  that moment, and a token that is taken out of the file is refused at once.
- **The proof stays the word for how the person signed in.** A grant to `user:oidc:alice` counts for alice at the
  command line and in the browser alike if the provider gives the same name in both (see the costs), and an older leader
  knows the word.
- The permissions of 0031, or the service of 0032, decide about a session's caller as about any other. They are not in
  the cookie.
- **Over `https` it is called `__Host-ostro_session`,** and that of a sign-in that has begun `__Host-ostro_signin`. A
  browser takes a cookie of such a name only from this host itself, encrypted, for the path `/` and without a `Domain`.
  The server reads only the names that fit its address, so one called `ostro_session` does not count there. Over
  `http://` a browser refuses the prefix: the names are `ostro_session` and `ostro_signin`, and nothing protects them.
- **Both are `HttpOnly`, `SameSite=Lax`, for the path `/`, and `Secure` unless the address is `http://`.** One of more
  than 4096 bytes is not made, since a browser would drop it without a word.
- **A session never has a group that begins with `system:`,** whoever signed it.
- If two cookies have the name, neither counts: nothing tells them apart.

**It counts at the console's port and nowhere else,** and only for a request without an `authorization` header. A header
decides alone, also when its token is not good. Turning the provider off ends its sessions, and a new key ends all.

### The routes

All are at the console's port, answer with `cache-control: no-store`, and are 404 where nobody can sign in.

| Request | What it does |
| --- | --- |
| `GET /auth/login?next=/flows/f` | Makes the secrets of this sign-in, keeps them in a signed cookie for 10 minutes, and sends the browser to the provider. |
| `GET /auth/callback` | Checks that this browser began it, changes the code for an ID token, checks that, sets the session and goes to `next`. |
| `POST /auth/token` | `{"token": "..."}` with a token of the file. 204 and the session, or 401 and a sentence. |
| `POST /auth/logout` | Takes the cookie away. 204. |

- **`next` is a path of this console,** or else `/`: no other host, no `//`, no backslash, no character that a browser
  would leave out.
- **The sign-in is bound to the browser and to the answer:** `state` is compared with the cookie's before anything else
  is looked at, the code needs the verifier whose SHA-256 the provider saw (RFC 7636), and the ID token must have the
  `nonce`. The cookie is taken away whatever comes of it.
- **The ID token is checked as a bearer's token is** in 0029, by signature, issuer and time, and then by a rule of its
  own: its `aud` has the client, and `azp`, if it is there, is the client. The audiences and clients of 0029 are for
  bearers and get no wider: the same ID token sent as a bearer is refused unless the operator listed the client.
  The access token is not used.
- **The secret goes in the header `authorization`** unless discovery lists ways and that one is not among them, and then
  in the form. A public client sends its name in the form. With both `OSTRO_OIDC_AUTH_URL` and `OSTRO_OIDC_TOKEN_URL`
  set discovery is not asked, so the secret goes in the header. For a provider that takes it only in the form, leave one
  of the two unset.
- **A failure is a page without a script** that says why in a sentence and leads back to `/auth/login`. The log has a
  warning. Neither has a code, a token or anything that the browser or the provider said, but for the error codes that
  the standards name and, in the log, the issuer that discovery gives if it is another than the setting's.

**The token form takes tokens of the file and no others.** One that the file does not have is not sent to the service of
`OSTRO_AUTH=webhook`: what somebody types into a form may be a password. A token in `system:servers` or `system:agents`
opens no session. A server's may speak for anybody (0028), and neither is a person's: a browser that had it would hand
that on with every click. An empty token is refused too, and so is an entry of the file that was made of one, already
when the file is read: `printf %s "$TOKEN" | sha256sum` makes it when `TOKEN` is not set. A server whose file has such
an entry therefore no longer starts, with or without a session key, and says which entry it is (0028).

### Requests from other pages

A browser sends a cookie whoever asks. The console already refuses each `POST` that does not have exactly one `Origin`,
of the host it is for (0015), with a token or without, and every call is a `POST`. So is signing in by a token and
signing out. These two and a session also need an `Origin` that is `OSTRO_CONSOLE_URL`, scheme and host, so that a page
over plain HTTP at the same host can neither use a session nor open or end one. `SameSite=Lax` stands behind that.

### `WhoAmI`

A new call of `Console` tells the page who is there. It is the one call that needs no caller, since it has to answer
somebody who is not signed in. It says what `GetMyAccess` of 0031 says, and whether the server asks who calls, how a
person can sign in here, and when the session ends.

## What this costs

- **One session cannot be withdrawn.** Signing out takes the cookie from this browser, and a copy of it stays good until
  it ends. What helps is a new key, which signs everybody out, fewer hours, or for a token of the file taking that out.
- **The key is one more secret to hand out** to all servers. Whoever has it can be anybody at the console, also an
  administrator. A new one needs a restart of each server, and until all have it a person is signed in at some of them.
- **A right that the provider takes away is late** by as long as the session lasts. So is another issuer or client in
  the settings: who signed in by the one before stays signed in until the session ends, unless the key changes too.
- **A deployment with `webhook` and no provider has only the token form.** People whom the service knows cannot sign in
  at the console, but for those with a token of the file.
- **Somebody in very many groups cannot sign in:** the cookie has no room. Let the provider send fewer.
- **Two sign-ins at once in one browser:** the one that began last can end, and the other is told to begin again.
- **Cookies do not tell ports apart.** Two deployments at one host name sign each other's people out. And a browser
  sends the session to every server on any port of the console's host, so whoever runs one there can use it until it
  ends. Give the console a host name of its own.
- **Somebody with an account can put a person into their session where the prefix does not protect.** No key is needed
  for it: the server makes a good cookie for whoever signs in, and nothing ties one to a browser. Without the prefix a
  page at a neighbouring name, or one over plain HTTP, can set such a cookie for the console's host, also while the
  person is signed in. They would then work under the other's name, and the other would see what they start. It gives
  nobody the person's rights. Over `https` the prefix stops both ways. What remains is a console over `http://`, and
  another `https` server on a port of the same host, which can set a cookie with the prefix.
- **The cookie of a token of the file shows its digest** to whoever holds it. That is nothing for a long random token. A
  weak one can be guessed from it.
- **`OSTRO_CONSOLE_URL` is one address.** A person who opens the console by another of its hosts cannot sign in there,
  by either way: the provider sends them to this one, where no sign-in began, and the form refuses the page's `Origin`.
- **The name may be another than at the command line.** Names, like groups, must be in the ID token. A provider may
  leave the profile's claims to its userinfo endpoint, which is not asked. The person is then named by `sub`, and a
  grant to `user:oidc:alice` does not count in the browser. Let the provider put the claim in the ID token.
- **The server must reach the provider** when somebody signs in, and not afterwards. At most 64 codes are exchanged at a
  time, and who comes then is told to try again. Anybody can begin a sign-in and end it with a made-up code, which costs
  the provider a request and takes one of the 64 places.

## Not done

- Signing out at the provider. Who signs out here is signed in again by a click if the provider still knows them.
- Refreshing a session, or asking the provider during one whether the person is still there.
- Several providers.
- Sessions that the servers keep, and with them a list of who is signed in.
- Names and groups that only the provider's userinfo endpoint has.
- A limit on how often somebody may try a token. It is a long random word, and not one that can be guessed.

## Checked by

The unit tests of `crates/server/src/signin.rs`: what a cookie is, which are refused, `next`, the proof against the
example of RFC 7636, and the settings. Those of `crates/server/src/identity.rs`: the empty token. Those of
`crates/server/src/oidc.rs`: the ID token's own rule, where the browser is sent, how the client says who it is, and what
the token endpoint may answer. `crates/server/tests/signin.rs` asks real servers with a provider that the test starts:
the whole way at the leader and at a standby, a change in the person's name, the cookie of one server at another, each
refusal of a sign-in, the names of the cookies over `https` and what is planted under others, the token form and a token
that is taken out of the file, the other port, a cookie beside a header, other origins, a server without a key, and the
settings that stop a start. `crates/server/tests/access.rs` walks every call that the protocol declares.
