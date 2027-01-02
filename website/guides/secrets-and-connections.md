---
title: Secrets and connections
description: Give a task the passwords and connections it declares, move your Airflow connections over, and know what is hidden and what is not.
---

# Secrets and connections

A task names the secrets it reads. The agent fetches their values for each attempt, from a place that you choose, and gives them to that task. A connection of Airflow is such a secret: the value of `AIRFLOW_CONN_...` works as it is.

::: info
%product% is an early prototype, not usable yet.
:::

The declaration and the lookup by namespace protect against mistakes, not against a hostile task. Read [what this does not protect against](#know-what-it-does-not-protect-against) before you put real passwords in.

## Use a connection in a task

Save this file as `orders.py`. The task declares the secret `warehouse`, reads it as a connection and gives its parts to `psycopg`. You can use any library for Postgres. It has to be installed in the Python that runs the tasks.

```python
import ostro
from ostro import flow, task


@task(secrets=["warehouse"])
def count_orders() -> int:
    import psycopg  # here, so that the module compiles on a machine without it

    warehouse = ostro.connection("warehouse")
    with psycopg.connect(
        host=warehouse.host,
        port=warehouse.port,
        user=warehouse.login,
        password=warehouse.password,
        dbname=warehouse.schema,
    ) as database:
        (count,) = database.execute("SELECT count(*) FROM orders").fetchone()
    return count


@flow(namespace="shop")
def orders() -> None:
    count_orders()
```

Set up as in the [quick start](/quick-start). Say where the value is, put your own address in place of the placeholders, and run the flow from the directory that holds the file:

```sh
export OSTRO_SECRETS=env
export OSTRO_SECRET_SHOP__WAREHOUSE='postgresql://USER:PASSWORD@db.example.com:5432/shop'
python -m ostro run orders
```

The variable is named after the namespace of the flow and the name of the secret. `ostro.secret("warehouse")` would give the same value as plain text.

`python -m ostro run` refuses a flow that declares secrets at once if `OSTRO_SECRETS` is not set.

Keep these rules for names:

- A name is 1 to 64 of `a-z`, `0-9`, `_` and `-`, and starts with a letter. A task has at most 32, each once.
- A name is looked up in the namespace of the flow, always. Two namespaces that use one connection each need their own copy.
- The namespace of a flow with secrets is 1 to 250 letters, digits, `_`, `.` or `-`.
- A task reads only what it declares. Any other name raises a `LookupError`.

## Take over your Airflow connections

The text of a secret that you read with `ostro.connection` is what Airflow reads from a variable `AIRFLOW_CONN_...`: a URI or a JSON object. Move the value as it is.

```json
{"conn_type": "postgres", "host": "db.example.com", "port": 5432, "login": "USER", "password": "PASSWORD", "schema": "shop"}
```

In a URI, percent-encode what is special, in the password for instance. The rules of reading are those of the Airflow Task SDK, in the version that the project pins. One thing is stricter: JSON that only Python accepts, such as `NaN`, and a password that is neither text nor a whole number of 64 bits are refused, because the agent could not hide such a password.

The name may have to change. `AIRFLOW_CONN_WAREHOUSE` becomes the secret `warehouse`. An id with a dot or another character that a name cannot have, or one that does not start with a letter, needs a new name.

```sh
export OSTRO_SECRET_SHOP__WAREHOUSE="$AIRFLOW_CONN_WAREHOUSE"
```

The task gets an `ostro.Connection`. It is not Airflow's class: there are no hooks and no methods such as `get_uri`. Give its fields to your library.

| Field | In Airflow |
| --- | --- |
| `type` | `conn_type`, with `postgresql` read as `postgres` |
| `host`, `port`, `login`, `password`, `schema` | the same names |
| `extra`, a dict | `extra_dejson` |

An Airflow Variable that holds a secret needs nothing of its own: make it a secret and read it with `ostro.secret`.

## Say where the values come from

The agent's `OSTRO_SECRETS` chooses one source: `env`, `file` or `exec`. No server ever has a value. The agent reads the values anew while it prepares each attempt, keeps them in memory only, and keeps nothing for the next one. So a value that you change is used by the next attempt.

Give all agents of a pool the same source with the same values. An attempt can go to any of them.

A value is at most 64 KiB of text in UTF-8.

### Variables of the agent

With `OSTRO_SECRETS=env`, a secret is the agent's variable `OSTRO_SECRET_<NAMESPACE>__<NAME>`: upper case, `-` written as `_`, and two underscores between the parts. The secret `crm-eu` of the namespace `shop` is `OSTRO_SECRET_SHOP__CRM_EU`.

- A changed value needs a restart of the agent.
- If the agent was started by an init of its own user that was given the variables too, as under `docker run --init`, every task can read all of them in `/proc/1/environ`. The agent warns at its start when its parent shows them. With `python -m ostro run` on Linux the command is such a parent.
- Two secrets can meet in one variable, as `crm-eu` and `crm_eu` do. Once both were asked for, neither is given. Until then the first one is. Where flows of several teams run, use another source.
- A name or a namespace with `__` or `--`, or a namespace that ends with `_` or `-`, is refused.
- A namespace with a dot makes a variable that a shell cannot `export`.

### Files

With `OSTRO_SECRETS=file`, a secret is the file `<namespace>/<name>` under the directory that `OSTRO_SECRETS_DIR` names, an absolute path. One line end at the end of the file is left out.

Every task of the agent can read the directory, as it is the same user.

In Kubernetes, make one Secret for each namespace of flows, with a key for each secret, and mount it under the namespace's name:

```sh
kubectl create secret generic flow-secrets-shop --from-file=warehouse=./warehouse
```

```yaml
# In the pod of the agent.
spec:
  containers:
    - name: agent
      env:
        - name: OSTRO_SECRETS
          value: file
        - name: OSTRO_SECRETS_DIR
          value: /var/run/flow-secrets
      volumeMounts:
        - name: shop-secrets
          mountPath: /var/run/flow-secrets/shop
          readOnly: true
  volumes:
    - name: shop-secrets
      secret:
        secretName: flow-secrets-shop
```

A link in the directory is followed only if it is one of those that such a volume makes. This was tested with the same links and directories built by hand, not with a volume that Kubernetes mounted.

### A program of yours

With `OSTRO_SECRETS=exec`, the agent runs the program that `OSTRO_SECRETS_EXEC` names, an absolute path, without a shell and without arguments. Use it for any other store.

The program reads one JSON object from standard input:

```json
{"namespace": "shop", "names": ["warehouse"]}
```

It writes this to standard output, without the names that it does not have, and exits with `0`:

```json
{"secrets": {"warehouse": "postgresql://USER:PASSWORD@db.example.com:5432/shop"}}
```

This program asks Vault, version 2 of its key and value engine. It expects the secret `warehouse` of the namespace `shop` at `secret/shop/warehouse`, with the text in the field `value`. For another store, replace the request.

```python
#!/usr/bin/env python3
"""Reads the secrets that a task declares from Vault, KV version 2."""

import json
import os
import sys
import urllib.error
import urllib.request

address = os.environ["VAULT_ADDR"]
with open(os.environ["VAULT_TOKEN_FILE"]) as file:
    token = file.read().strip()

asked = json.load(sys.stdin)
found = {}
for name in asked["names"]:
    request = urllib.request.Request(
        f"{address}/v1/secret/data/{asked['namespace']}/{name}",
        headers={"X-Vault-Token": token},
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as answer:
            found[name] = json.load(answer)["data"]["data"]["value"]
    except urllib.error.HTTPError as error:
        if error.code != 404:  # 404: there is no such secret, so leave the name out
            raise
json.dump({"secrets": found}, sys.stdout)
```

Make it executable, and set these for the agent:

```sh
export OSTRO_SECRETS=exec
export OSTRO_SECRETS_EXEC=/usr/local/bin/vault-secrets
export VAULT_ADDR=https://vault.example.com:8200
export VAULT_TOKEN_FILE=/var/run/vault/token
```

The two ways to answer have different results:

- A name left out of the answer means that the store does not have it. The task fails and is not retried.
- An exit status other than `0` means that the store could not be asked. This is the platform's failure, and the agent tries again.

The program has 10 seconds, and no more than is left of the time for preparing the attempt, which is 8 s by default. It may answer at most 1 MiB. What it writes to standard error is dropped, so run it by hand to see why it fails.

It gets the environment that tasks get. A token in a variable such as `VAULT_TOKEN` would be given to every task. A token in a file can be read by every task too, since all run as one user. What the program can reach, a task can reach, unless something other than the user tells them apart.

### When the store cannot be reached

While a store cannot be reached, the agent asks again, after a quarter of a second, then half a second, then every second, until the time for preparing the attempt is over: 8 s unless `OSTRO_ACCEPT_MS` says otherwise. Only then does the attempt fail, as the platform's failure. The platform tries it three times in all. So a task survives a store that is away for about 20 s. If the store is away longer, the task fails for good.

This holds once the feature `failure-cause` is enabled. Without it, a failed attempt counts against the task's own tries, and a task has one unless its `retry` says otherwise.

## Turn it on in a cluster

Do this in order:

1. Update every server and every agent, and the `ostro` package on the workers and on the machine that compiles.
2. Give every agent of the pools that run such flows `OSTRO_SECRETS` and the values, and restart it. [A restart ends the tasks that the agent runs](/learn/agents#stopping-a-task).
3. Enable the features, once for the cluster.
4. Compile and publish the flows.

```sh
ostro-server enable-feature failure-cause
ostro-server enable-feature secrets
```

::: warning
A feature cannot be turned off. Once you enable one, you cannot roll the servers back to a build that does not know it.
:::

```sh
python -m ostro compile orders --image DIGEST --pool default --out out
ostro-server put-flow out/orders.json
```

An agent without `OSTRO_SECRETS` does not take a task that declares secrets. The task waits for an agent of its pool that has the setting. The console says why it waits and names `OSTRO_SECRETS`.

## Give a command its secrets

A [command task](/guides/command-tasks) declares secrets the same way, with `container(..., secrets=[...])`:

```python
from ostro import container, flow

fetch_orders = container(
    command=["fetch-orders.sh"], inputs={}, secrets=["api_token"], name="fetch_orders"
)


@flow(namespace="shop")
def fetch() -> None:
    fetch_orders()
```

The command gets no value in a variable. `OSTRO_SECRETS_IN` names a directory with a file for each secret, named like the secret. A file holds the text and nothing after it, only the task's user can read it, and it goes when the attempt ends.

Here the secret `api_token` is a token. The script hands it to `curl` on standard input, so the token is not on a command line:

```sh
#!/bin/sh
# Asks for the orders with the token in the secret `api_token`.
set -eu
curl --fail --silent --show-error --config - https://api.example.com/orders <<END
header = "Authorization: Bearer $(cat "$OSTRO_SECRETS_IN/api_token")"
END
```

Do not put a value into a variable or an argument of a program that you start. Other processes of the same user can see both.

The SDKs for Rust and Go cannot declare secrets.

## Test a flow with made-up secrets

[`ostro.testing.run`](/reference/testing) takes the secrets of the flow's namespace in `secrets`. It never reads the real settings, also when you give none. Save this file as `test_where.py`:

```python
import unittest

import ostro
from ostro import flow, task, testing


@task(secrets=["warehouse"])
def where() -> str:
    warehouse = ostro.connection("warehouse")
    return f"{warehouse.host}:{warehouse.port}/{warehouse.schema}"


@flow(namespace="shop")
def where_is_it() -> None:
    where()


class Where(unittest.TestCase):
    def test_the_connection_is_read(self):
        made_up = {"warehouse": "postgresql://USER:PASSWORD@db.example.com:5432/shop"}
        run = testing.run(where_is_it, secrets=made_up)
        self.assertEqual(run.end, "succeeded", run.text)
        self.assertEqual(run.tasks["where"].output, "db.example.com:5432/shop")
```

```sh
python -m unittest test_where
```

Give made-up values. What a task prints is in `run.text` as it is, where a cluster's log has `***`. The same is true of `python -m ostro run`. Failure reasons have `***` in both.

A task that you call as a plain function has no secrets: `ostro.secret` and `ostro.connection` raise a `LookupError` there. Replace the one it calls with `mock.patch`.

## Know what is hidden

On a worker, the agent looks for the secrets of an attempt, and for the password of each that reads as a connection. It finds them as they are, as JSON writers and Python's `repr()` write them, and percent-encoded.

| Where | What happens |
| --- | --- |
| the stored log of the attempt | each becomes `***`, also what a command or a library prints |
| the reason of a failure | each becomes `***` |
| an output that holds one | the task fails and is not retried. What a task returns is kept in the history |

These are not hidden:

- A value of fewer than 6 characters, or a password that short. The agent's log says so once, with the name of the secret.
- The other parts of a connection by themselves: the host, the login, a key in `extra`. Make a token that must not be shown a secret of its own.
- A value written in another form, such as base64 or with `+` for a space, in pieces, or one line of a value with several.
- What an output by reference holds. The agent does not read it.
- The parameters of runs, and your source code. Do not write a value into either.
- What your task writes elsewhere, into a file or another system.

On the worker's disk, the log of a running attempt is as the task wrote it, until the attempt is over and the log is stored. Without object storage, and with `OSTRO_KEEP_LOGS`, such files stay. So do two others: a log whose place was lost when the machine went down, in the directory `broken`, and what went to the shared file `processes` because the attempt's own could not be opened. A command's files of secrets are there while it runs. If the worker was cut off, they stay until the next runner host starts. Keep `OSTRO_AGENT_DIR` on a disk in memory if none of this may reach a disk.

An agent that was restarted does not have the values, so it sends no more of the log of an attempt with secrets.

## Know what it does not protect against

All tasks of an agent run as one user. A hostile task can:

- read every file of the `file` source, the variables of an init under `env`, and ask what the `exec` program asks;
- read the secrets of a task that runs beside it: a command's files, what that task printed before it was stored and, where the system lets one process trace another, its memory;
- send its own secret out in a form that is not looked for.

Only another user or a container for each task would stop the first two, and that is [not built](/internals/not-built). Nothing stops the third.

Whoever may publish a flow in a namespace can read its secrets. There are no rights over secrets by flow or by person. The values do not travel between agents and servers. Their names do, and that traffic is [not encrypted](/internals/not-built).

## When something goes wrong

A failed task has a reason only once the feature `failure-cause` is enabled.

| Message | What to do |
| --- | --- |
| `the name of a secret must be 1 to 64 of …`, ``secret `x` is named twice``, `declares N secrets; a task may have 32` | correct the `secrets` of the task, then compile again |
| ``LocalError: `X` is not the name of a secret …`` from the test kit | correct the key in `secrets` |
| `the feature secrets is not enabled on this cluster` | run `ostro-server enable-feature secrets` |
| `a task declares secrets, so the namespace must be …` | rename the namespace of the flow |
| `Needs the feature secrets, which no agent of pool … has, of … connected. An agent has it once OSTRO_SECRETS is set there.`, in the console | set `OSTRO_SECRETS` on an agent of the pool. If it is set, update the `ostro` package that the agent's runner host uses |
| ``OSTRO_SECRETS is `env`, `file`, `exec` or not set, not …``, `OSTRO_SECRETS=file needs OSTRO_SECRETS_DIR, an absolute path`, `OSTRO_SECRETS_DIR: … is not a directory`, and the like for `exec` | the agent did not start: correct the setting it names |
| ``the task does not declare the secret `x` `` | add the name to the task's `secrets` |
| `… is available only inside a running task` | read the secret inside the task, not at the top of the module |
| ``the secret `x` is not a connection: …`` | write it as a URI or a JSON object. In a URI, percent-encode what is special |
| ``namespace `n` has no secret `x` `` | add it under the flow's namespace. With `file`, check the path and the mount. Not retried: trigger a new run |
| `… is longer than 65536 bytes`, `… is not text in UTF-8`, `… is not a file` | correct the value |
| `… is a link to another file, and only those that a Kubernetes volume makes are followed` | put the file itself there |
| `the variable … of the agent is meant for more than one secret …`, `… cannot be told from another one by the name of a variable` | rename the secret or the namespace, or use another source |
| ``output `return` holds the secret `x` or its password …`` | return what the task needed the secret for, not the secret |
| ``cannot read secret `x` of namespace `n`: …``, `cannot read … OSTRO_SECRETS_DIR is not there …` | check the directory and the mount on the worker |
| `cannot read … the program that OSTRO_SECRETS_EXEC names …` | run the program by hand with the same input. Check that it is executable, answers in time and exits with `0` |
| `…; it was asked again for 8000 ms` after one of the two above | the store was away all that time. The number is `OSTRO_ACCEPT_MS` |
| ``the secrets of namespace `n` (…) were not there in 8000 ms`` | the store is too slow: see why |
| `[the agent ended before the rest of this log was sent: it was not kept, as it may hold a secret]` | the agent was restarted while or after the task ran. Nothing to do |

The settings are listed in [Settings](/reference/settings#ostro-secrets), and the names of the SDK in the [SDK reference](/reference/sdk#secret). `docs/adr/0037-secrets-for-tasks.md` records the decision.
