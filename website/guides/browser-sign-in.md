---
title: Sign in from a browser
description: Let a person sign in at the console with your provider or with a token of the file, and keep a session in a cookie.
---

# Sign in from a browser

A person opens the [console](/guides/console) in a browser and signs in on its sign-in page, with your provider or with a token of the [file of tokens](/guides/tokens). The server runs the sign-in at the provider itself. The browser then keeps a session cookie, and the console's calls carry it, so the server knows who makes them.

::: warning
Signing in gives a name and groups, not a right: see [What you may do](#what-you-may-do). %product% is an early prototype, not usable yet.
:::

## Try it on the local stack

The file `compose.yaml` of the [local stack](/guides/local-stack) has one more server for this, in the profile `signin`. It asks who calls and takes the tokens of a file.

```sh
docker compose --profile signin up -d --build signin
```

Then open `http://localhost:7484`, by this address and no other. Enter one of the two tokens:

| Token | Who it is | What you see |
| --- | --- | --- |
| `ostro-play-alice` | `alice`, an administrator | the console, her name on the top bar, and `Sign out` under it |
| `ostro-play-bob` | `bob`, who has no role | `Nothing to show`, and that to an administrator he is `user:token:bob` |

Both tokens are written in `compose.yaml`. They are for this local stack only: never use them anywhere else. The server has a database of its own, no agents and no flows, so its console is empty. Each start of this server makes a new key, which signs everybody out. It does not restart by itself: if it stops, start it with the same command. `docker compose --profile signin down -v` stops the whole stack, this server too, and removes all its data.

## What you need

- A server that asks who calls, by `OSTRO_TOKENS`, `OSTRO_AUTH` or both, and serves the console, with `OSTRO_CONSOLE_LISTEN`.
- A file with a key that signs the sessions.
- The address of the console as people see it in a browser.
- A client at your OpenID Connect provider, with [`OSTRO_AUTH=oidc`](/guides/sign-in#set-up-openid-connect), or the file of tokens. With both, both ways work.

Without a key, nobody signs in at the console, and the routes under `/auth` answer 404.

## Make the key

```sh
(umask 077 && head -c 32 /dev/urandom > session-key)
```

- The file holds 32 bytes or more. The server takes them as they are, a line end included. It must be a regular file, or a link to one.
- Only the server's user should be able to read it. **Whoever has the key can be anybody at the console, an administrator too.**
- Give every server the same file. A person signs in at one server, and every server with the same key knows the session.
- A server reads the file at start. To change the key, write the new file on every server and restart each one. That signs everybody out. Until all are restarted, a person is signed in at some servers and not at others.

## Set up with a provider

Register a client for the console at the provider. Give it the redirect address `<console>/auth/callback`, where `<console>` is the value of `OSTRO_CONSOLE_URL`. In this example it is `https://ostro.example.com/auth/callback`.

```sh
export OSTRO_TOKENS=tokens.json
export OSTRO_ADMINS=user:oidc:alice
export OSTRO_AUTH=oidc
export OSTRO_OIDC_ISSUER=https://sso.example.com/realms/main
export OSTRO_OIDC_AUDIENCES=flows
export OSTRO_OIDC_GROUPS_CLAIM=realm_access.roles
export OSTRO_OIDC_CLIENT_ID=console
export OSTRO_OIDC_CLIENT_SECRET_FILE=console-secret
export OSTRO_SESSION_KEY_FILE=session-key
export OSTRO_CONSOLE_URL=https://ostro.example.com
export OSTRO_CONSOLE_HOSTS=ostro.example.com
export OSTRO_CONSOLE_LISTEN=127.0.0.1:7481
export OSTRO_CONSOLE_DIR=ui/dist
```

- `OSTRO_OIDC_CLIENT_ID` is the console's own client. It does not have to be listed in `OSTRO_OIDC_CLIENTS`.
- `OSTRO_OIDC_AUDIENCES` or `OSTRO_OIDC_CLIENTS` is still required. They are for the [tokens that programs send](/guides/sign-in#audience-or-client): the server does not apply them to the ID token of a browser sign-in.
- `OSTRO_OIDC_CLIENT_SECRET_FILE` holds the client's secret, one word. For a public client, which has none, leave the setting out.
- The name and the groups come from the ID token, by the [same settings](/guides/sign-in#names-and-groups) as for other tokens. The provider has to put them there: the server does not ask its userinfo endpoint. The server asks for the scopes of `OSTRO_OIDC_SCOPES`, `openid profile email` by default.
- The server finds the provider's two endpoints by discovery. `OSTRO_OIDC_AUTH_URL` and `OSTRO_OIDC_TOKEN_URL` name them instead. With both set, the server does not ask discovery and sends the client's secret in a header. For a provider that takes it only in the body, leave one of the two to discovery.
- In this example the console listens on the loopback address only. A [proxy](#behind-a-proxy) on that machine serves the `https://` address.

## Set up with the file of tokens only

```sh
export OSTRO_TOKENS=tokens.json
export OSTRO_ADMINS=user:token:alice
export OSTRO_SESSION_KEY_FILE=session-key
export OSTRO_CONSOLE_URL=https://ostro.example.com
export OSTRO_CONSOLE_HOSTS=ostro.example.com
export OSTRO_CONSOLE_LISTEN=127.0.0.1:7481
export OSTRO_CONSOLE_DIR=ui/dist
```

The sign-in page then has the token field alone.

## The address of the console

`OSTRO_CONSOLE_URL` is the one address at which people open the console: `https://HOST` or `https://HOST:PORT`, without a path. Its host, with the port if it has one, must be an entry of [`OSTRO_CONSOLE_HOSTS`](/reference/settings#ostro-console-hosts). A default port that is written out, `:443` with `https://` or `:80` with `http://`, is dropped by the server, as a browser does not send it. `OSTRO_CONSOLE_HOSTS` then lists the host without the port.

**Use `https://` for the console's address for anything but a laptop.** Over `http://` nothing protects the cookies. On the machine itself, `http://` with `localhost`, `127.0.0.1` or `[::1]` needs no other setting. Any other `http://` address needs `OSTRO_CONSOLE_INSECURE_HTTP=yes`, and is for a test only: whoever is on the network path can take a session and use it, or put a person into another's session. The server warns at start.

## Sign in on the console

Open the console. If the server asks who calls and nobody is signed in, the sign-in page `/signin` opens. After signing in, you return to the page that you asked for. The page offers what the server has:

- the button `Sign in with your account`, with a provider;
- the field `Token` and the button `Sign in with a token`, with a file of tokens;
- both, with `or` between them.

A server that asks nobody has no use for the page: `/signin` leads on to the console. Where there is no way in, the page says so:

| The page says | Why |
| --- | --- |
| `This console has no sign-in for a browser. The command line works with a token.` | the server asks who calls, and has no way to sign a person in; the page names `OSTRO_SESSION_KEY_FILE` and `OSTRO_CONSOLE_URL` |
| `This server cannot sign a person in from a browser. It asks who calls, and is older than browser sign-in. The command line works with a token.` | the server is of an older build than the page |
| `No server has answered yet. The page keeps asking.` | no server answers; the page asks again every 5 seconds |
| `The server cannot answer: …` | the server answers, and says why it cannot tell who is there |

Open the console by `OSTRO_CONSOLE_URL`. If you open it by another of its hosts, the page cannot sign you in. A token then gets `This console is at …: sign in and out there.`, where the address links to the sign-in page there. A sign-in with the provider fails at its last step.

## Sign in with the provider

1. Press `Sign in with your account`. The browser opens `/auth/login`, with the page to come back to in `next`, as in `/auth/login?next=/flows/f`. Only a path of this console is followed. Anything else leads to `/`.
2. The server makes the secrets of this sign-in, keeps them for 10 minutes in a signed cookie, `__Host-ostro_signin` over `https://` and `ostro_signin` over `http://`, and sends the browser to the provider.
3. You sign in at the provider.
4. The provider sends the browser back to `/auth/callback` with a code. The server checks that this browser began the sign-in, exchanges the code for an ID token (with PKCE) and checks the token: its signature, issuer and time, that `aud` has the client, that `azp`, if it is there, is the client, and its `nonce`.
5. The server sets the cookie of the session and sends the browser on to `next`.

A sign-in that fails shows a page that says why, with a link to begin again, and the server logs a warning.

## Sign in with a token of the file

Enter the token in the field `Token` and press `Sign in with a token`. Under the field the page says `A token from the server's tokens file. This page does not keep it.` The page sends the token to `POST /auth/token`. A refusal shows the server's sentence under the field.

A password manager of the browser may offer to keep the token. The page does not keep it, but the browser may. Decline, or sign in with the provider.

A script or a check can make the same call. The body goes through a pipe here, so that the token does not show in the list of processes:

```sh
printf '{"token": "%s"}' "$(cat alice-token)" |
  curl -i https://ostro.example.com/auth/token \
    -H 'origin: https://ostro.example.com' \
    -H 'content-type: application/json' \
    --data-binary @-
```

The answer is `204` with a `set-cookie` header for `__Host-ostro_session`. A browser sends `origin` by itself. With curl, send the value of `OSTRO_CONSOLE_URL` there, without a slash at the end. Without it, or with another one, the answer is `403`.

The cookie that curl gets stays with curl, and does not sign in your browser.

- The server takes only a token of the file. It does not send a token that the file lacks to a webhook: what somebody types into a form may be a password.
- It refuses an empty token.
- A token in `system:servers` or `system:agents` opens no session. A server's token may speak for anybody, and neither kind belongs to a person.

## Who is signed in

When somebody is signed in, the top bar shows the first letter of their name and the name; a narrower window shows the letter alone. Press it to see:

- the name;
- `Signed in by`: `account` for the provider, or `token`;
- `Groups`, or `none`;
- `Roles`, or `none`; the line is not there where [a service decides](/guides/policy-service);
- `Permissions`: what you may do;
- `Rights from`: `roles`, or `a service`;
- `Session ends`, written as the `Times` setting of the console says;
- the button `Sign out`.

At a server that asks nobody, the bar has none of this.

## The session

The session is a cookie: `__Host-ostro_session` if the console's address is `https://`, `ostro_session` if it is `http://`. The server reads only the name that fits its address. The cookie is `HttpOnly`, so the script of a page cannot read it, `SameSite=Lax`, for the path `/`, without a `Domain`, and `Secure` over `https://`. A browser takes a cookie whose name begins with `__Host-` only from the console's own host, over an encrypted connection. The cookie is signed with the key, not encrypted: whoever holds it can read what is in it.

| | Signed in with the provider | Signed in with a token of the file |
| --- | --- | --- |
| The cookie holds | the name, the groups and when it ends | a digest of the token and when it ends |
| Name and groups | as at the sign-in, until the next one | as the file has them now |
| A right taken away at the source | a group taken away at the provider counts until the session ends | a token taken out of the file is refused at once |
| The proof | `oidc` | `token` |

A session lasts `OSTRO_SESSION_HOURS`, 8 by default, and use does not prolong it. No server keeps it: each checks the signature. It counts at the console's port only, and only for a call that comes from a page of `OSTRO_CONSOLE_URL` and has no `authorization` header. When a call has an `authorization` header, that header alone decides. A session never has a group that begins with `system:`. Turning the provider off ends the sessions that it opened, and a new key ends them all.

## When a session ends

A session ends when its time is up, when its token leaves the file, or when somebody switches off the provider's sign-in. The console does not watch the clock. When the server refuses a call, or when the window gets the focus again, the console asks the server who is signed in, and so learns of the end. The pages ask for data at intervals, so this happens soon unless updates are paused. Once the console knows, the sign-in page opens with a line that says why. Usually the line is `Your session has ended.`, since the browser drops the cookie at the end. Otherwise it is the server's sentence, such as `The session no longer counts: sign in again.` After you sign in, you return to the page that you were on. The console drops what the pages had loaded.

## What you may do

You may do what any caller may: what [roles](/guides/roles), or [a service of yours](/guides/policy-service), give your name and groups. A grant to `user:oidc:alice` counts for her at the command line and in the browser alike, if the provider gives the same name in both. The name in the browser comes from the ID token alone. With a token of the file the subject is `user:token:alice`. The console [says what you may not do](/guides/console#signing-in-and-rights).

## Sign out

Press your name on the top bar, then `Sign out`. The sign-in page opens, and signing in again leads back to the page that you left. If signing out fails, the console says `You are still signed in.` and why.

The button sends `POST /auth/logout`, which answers `204` and removes the cookie from this browser. The server accepts this request only from a page of `OSTRO_CONSOLE_URL`.

Signing out here does nothing at the provider: if it still knows you, the next `Sign in with your account` signs you in again at once. A copy of the cookie that somebody made stays valid until the session ends.

## The `WhoAmI` call

The console's pages ask who is signed in with a call of the console's service: `/ostro.console.v1.Console/WhoAmI`, in gRPC-web as the console's other calls. It is the one call that needs no caller. The command [`whoami`](/reference/cli#whoami) is another call.

| Field | What it says |
| --- | --- |
| `name` | who is calling; empty if nobody is signed in, or the server asks nobody |
| `groups` | the caller's groups |
| `proven` | `oidc`, `webhook` or `token`; empty as `name` is |
| `roles` | the caller's roles; none with `OSTRO_AUTHZ=webhook` |
| `permissions` | what the caller may do; all six at a server that asks nobody |
| `decided_by` | `roles` or `webhook` |
| `asked` | whether this server asks who calls |
| `ways` | how a person can sign in: `provider` with the path `/auth/login`, `token` with `/auth/token`; empty where nobody can |
| `expires_ms` | when the session ends; absent if the caller is not known by one |

A session or a token that no longer counts gets the answer that no caller at all would get. Such a token also leaves a warning in the log: `took a caller for nobody: …`. When the server knows a caller but cannot tell what they may do, it answers `UNAVAILABLE`.

## Behind a proxy

The servers have no TLS. For an `https://` address, put a proxy that terminates TLS in front of the console's port. The proxy has to pass on two headers as the browser sent them:

- `Host`, which the server compares with `OSTRO_CONSOLE_HOSTS`;
- `Origin`, which every `POST` needs, with the same host. A session, the token form and signing out need it to be `OSTRO_CONSOLE_URL`: scheme, host and port.

The proxy may spread requests over several servers that have the same settings and key. A sign-in that begins at one can end at another.

## When it does not work

The sign-in page says:

| Message | Cause | What to do |
| --- | --- | --- |
| `Needs a token.` | the field is empty | enter the token |
| `The server took the token, but this browser kept no session. It has to allow cookies for this address.` | the browser did not keep the cookie | allow cookies for the console's address |
| `The server took the token, and did not answer who is signed in. The page keeps asking.` | no answer after the sign-in | wait, and check the servers |
| `The server did not answer.` | the connection failed, or no answer came within 10 seconds | check the servers and the proxy |
| `The server refused with status … and no reason.` | an answer without a text, such as a `403` because a proxy changed `Origin`, or an error page of a proxy | check the address and the proxy |
| `You are still signed in. …` | signing out failed; the reason follows | correct it and sign out again |

A sign-in at the provider that fails shows `You are not signed in: …`.

| Message | Cause | What to do |
| --- | --- | --- |
| `the sign-in did not begin in this browser at this address, or it is over already` | the console was opened by another host than that of `OSTRO_CONSOLE_URL`; the page of the callback was loaded again; a second sign-in began in the same browser; the servers have different keys | open the console by `OSTRO_CONSOLE_URL` and begin again; check the key files |
| `the sign-in took more than 10 minutes` | the time at the provider was too long | begin again |
| `the sign-in provider answered with an error (…)` | the provider refused; the code says why, such as `access_denied` or `invalid_scope` | check the client, its redirect address and the scopes at the provider |
| `the sign-in provider's answer has no code` | the provider sent neither a code nor an error | check the client at the provider |
| `the sign-in provider's token endpoint answered …` | the provider would not give a token for the code | check the client's secret and the redirect address |
| `the sign-in provider gave no ID token` | the answer had no `id_token` | check that the client is set up for OpenID Connect |
| ``the ID token is not for this console: its `aud` does not have OSTRO_OIDC_CLIENT_ID``, or ``… its `azp` is not OSTRO_OIDC_CLIENT_ID`` | the ID token is for another client | check `OSTRO_OIDC_CLIENT_ID` and the client at the provider |
| ``the ID token is not of this sign-in: its `nonce` is another`` | the provider did not repeat the value of this sign-in | begin again; if it stays, check the provider |
| a message about the issuer, the expiry, the name or the keys | the ID token fails a [check of every token](/guides/sign-in#when-it-does-not-work) | see that table |
| `there are too many groups for the cookie of a session` | the cookie would be larger than a browser keeps | have the provider put fewer groups into the ID token |
| `the sign-in provider did not answer as it should, and may do so in a moment` | the provider or its keys could not be reached, the secret file could not be read, 64 sign-ins were waiting already, or it took more than 25 seconds | try again; the log line `a sign-in at the console failed, and may succeed later: …` has the reason |

The other answers:

| What you see | Cause | What to do |
| --- | --- | --- |
| `/auth/token`: 401, `This token is for a program of this system, …` | the token is a server's or an agent's | use a person's token |
| `/auth/token`: 401, `This token is not in the server's file of tokens, …` | only tokens of the file are taken here | with a provider, use `/auth/login` |
| `/auth/token` or `/auth/logout`: 403, `This console is at …: sign in and out there.` | the console was opened by another of its hosts, or over the other scheme | open it by `OSTRO_CONSOLE_URL` |
| `/auth/token`: 400, `The body has to be {"token": "..."}.` | another body | send that JSON |
| `/auth/token`: 413 | the body is over 8 KiB | send the token only |
| a `403` without text | the `Host` is not in `OSTRO_CONSOLE_HOSTS`, or a `POST` has no `Origin` of that host | check the address and the proxy |
| a `404` under `/auth` | nobody can sign in here, or not in this way | check the [settings](/reference/settings#browser-sign-in) and the log at start |
| `the cookie is no session of this console: sign in again` | the cookie was signed with another key, or changed, or there are two of the name | delete the site's cookies and sign in again; check the key files |
| `the session has ended: sign in again` | it is older than `OSTRO_SESSION_HOURS` | sign in again |
| `the session no longer counts: sign in again` | its token left the file, or the provider sign-in was switched off | sign in another way |
| `a session counts only for a page of …` | the page's address is not `OSTRO_CONSOLE_URL`, or the call has no `Origin` | open the console by `OSTRO_CONSOLE_URL`; check the proxy |

At start:

| Message | What to do |
| --- | --- |
| `OSTRO_OIDC_CLIENT_ID signs people in at the console and needs OSTRO_SESSION_KEY_FILE, …` | make a key and set the setting |
| `a sign-in at the console needs OSTRO_CONSOLE_URL, its address in a browser` | set it |
| `a key has 32 bytes at least, and it has …` | make a longer key |
| `OSTRO_CONSOLE_URL: its host is not in OSTRO_CONSOLE_HOSTS, …` | add the host as it is written in the address, without a default port |
| `OSTRO_CONSOLE_URL has more than a host: the console is at the root of one` | remove the path |
| `OSTRO_CONSOLE_URL is not encrypted, …` | use `https://` |
| `OSTRO_SESSION_HOURS is a number of hours from 1 to 168` | correct the value |
| log: `set and not used, as …: …` | a setting of the browser sign-in has nothing to act on; the line says why |

## What it costs and what is not built

- Nobody can withdraw a single session. To end it early, change the key, which signs everybody out, or take its token out of the file. A smaller `OSTRO_SESSION_HOURS` limits how long a lost cookie counts.
- The key is one more secret on every server, and whoever has it can be anybody at the console. Changing it means restarting every server.
- A right that the provider takes away counts until the session ends. The same holds after a change of the issuer or the client in the settings: old sessions count until they end, unless the key changes too.
- With `OSTRO_AUTH=webhook` and no provider, only the tokens of the file work in a browser. People whom your service knows cannot sign in at the console.
- A person in very many groups cannot sign in with the provider: the cookie has no room.
- The name, like the groups, must be in the ID token. A provider that leaves the profile's claims to its userinfo endpoint names the person by `sub` in the browser, and a grant to `user:oidc:alice` then does not count there. Have the provider put the claim in the ID token.
- With both `OSTRO_OIDC_AUTH_URL` and `OSTRO_OIDC_TOKEN_URL` set, the client's secret goes in a header. A provider that takes it only in the body needs one of the two left to discovery.
- The cookie of a token's session shows the token's digest to whoever holds it. A long random token loses nothing by this. A weak token can be guessed from the digest.
- Of two sign-ins at once in one browser, the one that began first can fail.
- Cookies do not tell ports apart. Two deployments at one host name sign each other's people out. A browser sends the session to every server on any port of the console's host, so whoever runs a server there can use the session until it ends. Give the console a host name of its own.
- Somebody with an account can put a person into their own session where the `__Host-` name does not protect. The person then works under the other's name, and the other sees what they start. It gives nobody the person's rights. Over `http://`, a page at a neighbouring host name or somebody on the network path can do this. Over `https://` the `__Host-` name stops both. Another `https://` server on a port of the same host can still do it.
- `OSTRO_CONSOLE_URL` is one address. A person who opens the console by another of its hosts cannot sign in there, by either way.
- Anybody can begin a sign-in and end it with a made-up code. That costs the provider a request and takes one of the 64 places.
- The log has no line for a sign-in that succeeded.
- Not built: signing out at the provider, renewing a session or asking the provider during one, several providers, a list of who is signed in, names and groups from the provider's userinfo endpoint, and a limit on tries of a token. The console has no page for roles and grants, and none for [the record of who did what](/guides/audit).
- The project's browser tests do not cover a sign-in at a provider or the `__Host-` cookie names of an `https` address. Tests of the server check those names.

The record behind this is `docs/adr/0033-browser-sign-in.md`.
