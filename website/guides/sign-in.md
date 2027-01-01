---
title: Connect your sign-in
description: Let a server take callers from an OpenID Connect provider or from a webhook, beside the file of tokens.
---

# Connect your sign-in

Your company has a place where people sign in already. A server can take that place's word about whose a token is. Servers, agents and automation go on with [tokens of a file](/guides/tokens).

::: warning
Signing in gives a caller a name and groups, not a right: what it may do is decided by [roles](/guides/roles) or by [a service of yours](/guides/policy-service). With a provider, everyone who has a token of it that passes the audience or client check is known to the server. The servers have no TLS: every token crosses the network to them unencrypted. Use a network that nobody else listens to, or a proxy that encrypts. %product% is an early prototype, not usable yet.
:::

## Choose a way

| Way | Setting | For |
| --- | --- | --- |
| [A file of tokens](/guides/tokens) | `OSTRO_TOKENS` | agents, servers and automation |
| Tokens that a provider signed | `OSTRO_AUTH=oidc` | people and services that sign in at one OpenID Connect provider |
| A webhook | `OSTRO_AUTH=webhook` | any other sign-in: a service of yours says whose a token is |

`OSTRO_AUTH` chooses one of `oidc` and `webhook`, or `none`, which is the default. The file of `OSTRO_TOKENS` works beside either and is asked first. A token that the file has is not sent anywhere.

Keep the servers' and agents' tokens in the file. Only the file can say that a token is a server's: a group whose name begins with `system:` is left out when it comes from a provider or a webhook. A server that has a way to sign in and no file warns at start. Then no agent can attach, a [standby cannot pass a change on](/guides/tokens#a-change-made-at-a-standby), and a webhook is also sent the tokens of servers and agents.

Give every server the same settings. Any server may lead, and the server that a call reaches checks the token.

## Set up OpenID Connect

This example has a provider at `https://sso.example.com/realms/main`:

```sh
export OSTRO_TOKENS=tokens.json
export OSTRO_AUTH=oidc
export OSTRO_OIDC_ISSUER=https://sso.example.com/realms/main
export OSTRO_OIDC_AUDIENCES=flows
export OSTRO_OIDC_GROUPS_CLAIM=realm_access.roles
```

A token of this provider holds claims such as these. This is the decoded content, not a token:

```json
{
  "iss": "https://sso.example.com/realms/main",
  "aud": "flows",
  "azp": "console",
  "sub": "<the id of the person at the provider>",
  "preferred_username": "Alice",
  "exp": 1893456000,
  "realm_access": {"roles": ["data-eng", "platform-admins"]}
}
```

With the settings above the server knows this caller as `alice`, in the groups `data-eng` and `platform-admins`. To let it do something, give a [role](/guides/roles) to one of the groups or to `user:oidc:alice`.

- The issuer is compared with the `iss` of a token character by character.
- The server finds the keys by discovery, under the issuer at `/.well-known/openid-configuration`. The issuer that discovery names must be the same text.
- For a provider without discovery, or one that the servers reach at another address than its tokens name, set `OSTRO_OIDC_JWKS_URL` to the address of its keys.
- Both addresses must begin with `https://`. `OSTRO_OIDC_INSECURE_HTTP=yes` allows `http://` for a test on one machine only: whoever can alter that answer can sign tokens.
- The accepted algorithms are RS256, RS384, RS512, PS256, PS384, PS512, ES256 and ES384. RSA keys under 2048 bits are left out.
- A token must have `exp`. The clocks of the server and the provider may differ by `OSTRO_OIDC_LEEWAY_S` seconds.
- The kind of a token is not checked. An ID token that passes is taken like an access token.

A server fetches the keys at start, every ten minutes, and when a token names a key that it does not hold, though for that reason once a minute at most. It starts even when the provider is down. Until it has the keys, it refuses the provider's tokens. It holds 100 keys at most. When the provider has more that can sign a token, the server holds the first 100 and warns `the sign-in provider has N keys that can sign a token, and the first 100 are held`.

### Audience or client

Set `OSTRO_OIDC_AUDIENCES`, `OSTRO_OIDC_CLIENTS`, or both. Each is a list of names separated by commas. Without either, the server does not start: a provider signs tokens for every application of a company, and a token given to any of them would sign that person in here.

- `OSTRO_OIDC_AUDIENCES`: the `aud` of a token must have one of the names.
- `OSTRO_OIDC_CLIENTS`: the `azp` of a token must be one of the names.
- With both, a token must pass both.

Prefer audiences where your provider sets them. `aud` says whom a token is for. `azp` says who asked for it. With clients alone, a token that `console` got for another service is accepted here too, and that service can present it.

Many providers put another application's name in `aud` and say in `azp` whom they gave the token to. For such a provider, set this in place of the audiences:

```sh
export OSTRO_OIDC_CLIENTS=console
```

### Names and groups

The name is the first claim of `OSTRO_OIDC_NAME_CLAIMS` that is a string with something in it. The default is `preferred_username,sub`. ASCII letters of the name are put in lower case. Where people may change their own `preferred_username`, one can take a name that another had: list `sub` alone there.

`email` may be listed:

```sh
export OSTRO_OIDC_NAME_CLAIMS=email,sub
```

An address counts only in a token whose `email_verified` is `true`, the value and not a string. Without that it is passed over for the next claim. `OSTRO_OIDC_UNVERIFIED_EMAIL=yes` lifts this rule. Set it only for a provider that controls every address and does not send `email_verified`: where people set their own address, one could enter another's.

The groups come from `OSTRO_OIDC_GROUPS_CLAIM`, `groups` by default. It is the name of a claim or a path to one with dots, such as `realm_access.roles`. A claim with the whole name is tried first. The claim is a list or one string, and a leading `/` of a group is left out. A token without the claim gives no groups.

A caller is refused when the name is blank, begins or ends with white space, is longer than 256 bytes, or has a control, invisible or text-direction character. So is a caller with more than 256 groups. A single group that fails the same check is left out. The same holds for a webhook.

### A provider behind your own certificate authority

Name a PEM file with the certificates of your authority:

```sh
export OSTRO_CA_FILE=company-ca.pem
```

The server trusts them besides those of the system, for every HTTPS request that it makes to a provider or a webhook. It reads the file at start. A file that is missing, is not PEM or has no certificate stops the start. `SSL_CERT_FILE` and `SSL_CERT_DIR` replace the system's certificates. No setting turns the check of a certificate off.

A server that finds no certificate at all warns: `no root certificate is trusted, so no https:// request succeeds: …`.

## Present a token

For the command line, a person gets a token from the provider with the provider's own tools. The command line does not fetch or renew tokens. Give it to the command line as any other token:

```sh
export OSTRO_TOKEN_FILE=my-token
ostro-server leader
```

The command line reads the file at each command. When the token expires, write a new one to the file.

People can also [sign in from a browser](/guides/browser-sign-in), and then the server gets the token from the provider itself.

## Ask a webhook

For any other sign-in, a server asks a service of yours about each token that the file does not have. No code is loaded into the server.

```sh
export OSTRO_TOKENS=tokens.json
export OSTRO_AUTH=webhook
export OSTRO_AUTH_WEBHOOK=https://sign-in.example.com/whose
export OSTRO_AUTH_WEBHOOK_TOKEN_FILE=webhook-token
```

The server sends a `POST` with the caller's token:

```http
POST /whose HTTP/1.1
host: sign-in.example.com
authorization: Bearer THE-SERVERS-OWN-TOKEN
content-type: application/json

{"token": "THE-CALLERS-TOKEN"}
```

The `authorization` header is there when `OSTRO_AUTH_WEBHOOK_TOKEN_FILE` is set. The file is read for each question, so its token can be replaced while the server runs.

The service answers with status 200, for a token that is somebody's and for one that is nobody's:

```json
{"authenticated": true, "name": "alice", "groups": ["data-eng"], "expires_s": 60}
```

```json
{"authenticated": false}
```

- With `true`, both `name`, a string, and `groups`, a list of strings that may be empty, are required. The name is taken as it is, and a leading `/` of a group stays. Other fields are ignored.
- `expires_s` is a whole number of seconds from 0. The server goes by the answer that long without asking again, 300 seconds at most, counted from when the question was sent. Without it, the server asks for each call. A token that you withdraw stays good for up to that long.
- A `false` counts for 5 seconds. So does an answer whose name or number of groups is [not taken](#names-and-groups), whatever its `expires_s`.
- Each server remembers up to 10,000 answers that name somebody and, apart from them, 10,000 that name nobody. It keeps them by the SHA-256 of the token.
- A server has at most 64 questions open at once. A call waits for its turn within the 3 seconds that it has for an answer. Calls that come at once with one token that is not remembered yet may each ask the service, up to those 64. A call whose turn comes later takes the answer from memory, if it still counts.

Anything else is a failure: another status, a redirect, a body that is not a JSON object of this form, more than 1 MiB, or no answer within 3 seconds. The call is refused as `UNAVAILABLE` with `the sign-in service did not answer`, and the log has the reason. Nobody is let in on a guess. An answer that still counts is not asked for again.

The service is asked over `https://`. `OSTRO_AUTH_WEBHOOK_INSECURE_HTTP=yes` allows `http://` for a test on one machine only.

::: warning The service sees tokens and names people
It is sent every token that the file does not have, mistyped and withdrawn ones too. It can say of any caller that they are anybody. Trust it as you trust the file.
:::

## What a refused caller sees

A refused call has the status `UNAUTHENTICATED` and a message that says which check failed, never what the token held. The server logs a warning that starts with `refused a request:`. The one other status here is `UNAVAILABLE`, when a webhook does not answer. A caller that is known and lacks a right is refused [another way](/guides/roles#when-something-is-refused).

When the keys of a provider cannot be fetched, the log says `cannot fetch the sign-in provider's keys`, then either `nobody signs in` or `those it gave before still count`, the time of the next try and the reason. The wait is 1 second at first and doubles up to 60 seconds. When the keys arrive, the log says `the sign-in provider's keys are here`.

A token of a provider is good until it expires: nothing asks the provider whether it withdrew one. While the provider cannot be reached, the keys that a server holds still count.

## What is not built yet

- The console's pages have no sign-in page: see [Sign in from a browser](/guides/browser-sign-in) for what works today.
- A role counts for [all flows](/guides/roles#what-is-not-built).
- There is one provider. A webhook can check the tokens of several.
- Groups that only the provider's userinfo endpoint has are not read.
- Requests do not go through a proxy: the servers must reach the provider or the webhook themselves.
- A server presents no client certificate, and has no TLS on its own ports.
- A server takes about 16 KiB of headers on a call. This is from the source of its HTTP library and was not measured. A person with very many or long groups can be refused there.

## When it does not work

| Message | Cause | What to do |
| --- | --- | --- |
| `no such token is known here, and it is no signed token (JWT) …` | the file does not have the token, and it is not a signed token with an accepted algorithm | check the token; a provider's token must be a signed JWT |
| `the token is not from the issuer "…"` | the `iss` of the token is another text than `OSTRO_OIDC_ISSUER` | copy the issuer exactly |
| `the token has expired` | its `exp` has passed, more than the leeway ago | get a new token; check the clocks |
| ``… its `aud` has none of OSTRO_OIDC_AUDIENCES``, or ``… its `azp` is none of OSTRO_OIDC_CLIENTS`` | the token is for another application | get a token for this one, or correct the list |
| `none of OSTRO_OIDC_NAME_CLAIMS names the caller in this token` | no listed claim can name the caller; `: its e-mail address is not verified` is added when that was why | list a claim that your tokens have |
| `the sign-in provider's keys are not available` | the server has no key that it can use | read the server's log |
| `the token is signed with a key that the sign-in provider does not have` | the key is new, or the token is of another provider's key | try again after a minute |
| `no such token is known here, nor to the sign-in service` | the webhook answered `false` | check the token and the service |
| `the sign-in service did not answer` | the webhook failed, or answered in another form | read the log line that starts with `OSTRO_AUTH_WEBHOOK:` |
| log: `it is of the issuer "…", and OSTRO_OIDC_ISSUER is "…"` | discovery names another issuer | set the issuer to the text that discovery names |
| start: `OSTRO_AUTH is one of none, oidc or webhook` | the value is misspelt or empty | correct it, or leave the variable out |
| start: `OSTRO_AUTH=oidc needs OSTRO_OIDC_AUDIENCES or OSTRO_OIDC_CLIENTS: …` | neither list is set | set one |
| start: `… is not encrypted, …` | an address begins with `http://` | use `https://` |
| start: `… and OSTRO_NO_AUTH=yes contradict each other: set one of them` | both are set | remove `OSTRO_NO_AUTH` |

The settings and what a wrong value does are listed in [Settings](/reference/settings#sign-in). The record behind this is `docs/adr/0029-sign-in-modules.md`.
