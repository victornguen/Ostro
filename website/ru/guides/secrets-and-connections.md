---
title: Секреты и подключения
description: Дайте задаче пароли и подключения, которые она объявляет, перенесите подключения из Airflow и узнайте, что скрывается, а что нет.
---

# Секреты и подключения

Задача называет секреты, которые читает. Агент получает их значения для каждой попытки из того места, которое вы выбрали, и отдает этой задаче. Подключение Airflow — такой же секрет: значение `AIRFLOW_CONN_...` подходит без изменений.

::: info Примечание
%product% — ранний прототип, пользоваться им пока нельзя.
:::

Объявление и поиск по пространству имен защищают от ошибок, а не от враждебной задачи. Прежде чем класть настоящие пароли, прочитайте, [от чего это не защищает](#от-чего-это-не-защищает).

## Использовать подключение в задаче

Сохраните этот файл как `orders.py`. Задача объявляет секрет `warehouse`, читает его как подключение и передает его части в `psycopg`. Библиотека для Postgres может быть любой. Она должна быть установлена в том Python, который выполняет задачи.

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

Подготовьтесь, как в [быстром старте](/ru/quick-start). Укажите, где лежит значение, подставив свой адрес вместо заглушек, и запустите поток из каталога с этим файлом:

```sh
export OSTRO_SECRETS=env
export OSTRO_SECRET_SHOP__WAREHOUSE='postgresql://USER:PASSWORD@db.example.com:5432/shop'
python -m ostro run orders
```

Имя переменной составлено из пространства имен потока и имени секрета. `ostro.secret("warehouse")` вернул бы то же значение обычным текстом.

Если `OSTRO_SECRETS` не задана, `python -m ostro run` сразу отказывается запускать поток, который объявляет секреты.

Правила для имен:

- Имя — от 1 до 64 символов из `a-z`, `0-9`, `_` и `-`, первый — буква. У задачи не больше 32 имен, без повторов.
- Имя всегда ищется в пространстве имен потока. Если одно подключение нужно двум пространствам имен, каждому нужна своя копия.
- Пространство имен потока с секретами — от 1 до 250 букв, цифр, `_`, `.` или `-`.
- Задача читает только то, что объявила. Любое другое имя вызывает `LookupError`.

## Перенести подключения из Airflow

Текст секрета, который читают через `ostro.connection`, — это то, что Airflow читает из переменной `AIRFLOW_CONN_...`: URI или объект JSON. Переносите значение как есть.

```json
{"conn_type": "postgres", "host": "db.example.com", "port": 5432, "login": "USER", "password": "PASSWORD", "schema": "shop"}
```

В URI специальные символы, например в пароле, кодируйте через `%`. Правила чтения те же, что в Airflow Task SDK той версии, которая зафиксирована в проекте. Строже одно: JSON, который принимает только Python, например с `NaN`, и пароль, который не является ни текстом, ни целым числом в 64 бита, не принимаются, потому что агент не смог бы скрыть такой пароль.

Имя, возможно, придется поменять. `AIRFLOW_CONN_WAREHOUSE` становится секретом `warehouse`. Идентификатору с точкой или другим символом, которого в имени быть не может, а также начинающемуся не с буквы, нужно новое имя.

```sh
export OSTRO_SECRET_SHOP__WAREHOUSE="$AIRFLOW_CONN_WAREHOUSE"
```

Задача получает `ostro.Connection`. Это не класс Airflow: в нем нет хуков и методов вроде `get_uri`. Передавайте его поля своей библиотеке.

| Поле | В Airflow |
| --- | --- |
| `type` | `conn_type`, причем `postgresql` читается как `postgres` |
| `host`, `port`, `login`, `password`, `schema` | те же имена |
| `extra`, словарь | `extra_dejson` |

Variable из Airflow, в которой лежит секрет, ничего особенного не требует: сделайте ее секретом и читайте через `ostro.secret`.

## Указать, откуда берутся значения

Настройка агента `OSTRO_SECRETS` выбирает один источник: `env`, `file` или `exec`. Ни один сервер значений не получает. Агент читает их заново, пока готовит каждую попытку, держит только в памяти и не сохраняет для следующей. Поэтому измененное значение достается уже следующей попытке.

Всем агентам одного пула задайте один и тот же источник с одними и теми же значениями. Попытка может достаться любому из них.

Значение — это не больше 64 КиБ текста в UTF-8.

### Переменные агента

При `OSTRO_SECRETS=env` секрет — это переменная агента `OSTRO_SECRET_<NAMESPACE>__<NAME>`: буквы заглавные, `-` записывается как `_`, между частями два подчеркивания. Секрет `crm-eu` из пространства имен `shop` — это `OSTRO_SECRET_SHOP__CRM_EU`.

- Чтобы значение сменилось, агента нужно перезапустить.
- Если агента запустил init-процесс того же пользователя, получивший те же переменные, как при `docker run --init`, любая задача может прочитать их все в `/proc/1/environ`. Агент предупреждает об этом при старте, если его родитель их показывает. При `python -m ostro run` в Linux таким родителем оказывается сама команда.
- Два секрета могут сойтись в одной переменной, как `crm-eu` и `crm_eu`. Когда запрошены оба, не выдается ни один. До этого первый выдается. Там, где работают потоки нескольких команд, берите другой источник.
- Имя или пространство имен с `__` или `--`, а также пространство имен, которое оканчивается на `_` или `-`, не принимается.
- Из пространства имен с точкой получается переменная, которую оболочка не может задать через `export`.

### Файлы

При `OSTRO_SECRETS=file` секрет — это файл `<namespace>/<name>` в каталоге из `OSTRO_SECRETS_DIR`, абсолютном пути. Один перевод строки в конце файла отбрасывается.

Любая задача агента может читать этот каталог, потому что работает от того же пользователя.

В Kubernetes заведите по одному Secret на каждое пространство имен потоков, с ключом на каждый секрет, и смонтируйте его под именем этого пространства:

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

По ссылке в этом каталоге агент переходит, только если это одна из тех, что создает такой том. Проверено это на таких же ссылках и каталогах, собранных вручную, а не на томе, смонтированном Kubernetes.

### Своя программа

При `OSTRO_SECRETS=exec` агент запускает программу из `OSTRO_SECRETS_EXEC`, абсолютный путь, без оболочки и без аргументов. Так подключают любое другое хранилище.

Программа читает со стандартного ввода один объект JSON:

```json
{"namespace": "shop", "names": ["warehouse"]}
```

На стандартный вывод она пишет вот что, без тех имен, которых у нее нет, и завершается с кодом `0`:

```json
{"secrets": {"warehouse": "postgresql://USER:PASSWORD@db.example.com:5432/shop"}}
```

Эта программа обращается к Vault, к движку key/value версии 2. Секрет `warehouse` пространства имен `shop` она ищет по пути `secret/shop/warehouse`, а текст берет из поля `value`. Для другого хранилища замените запрос.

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

Сделайте ее исполняемой и задайте агенту:

```sh
export OSTRO_SECRETS=exec
export OSTRO_SECRETS_EXEC=/usr/local/bin/vault-secrets
export VAULT_ADDR=https://vault.example.com:8200
export VAULT_TOKEN_FILE=/var/run/vault/token
```

Два вида отказа приводят к разным результатам:

- Имя, которого нет в ответе, означает, что в хранилище такого секрета нет. Задача завершается ошибкой и не повторяется.
- Код завершения, отличный от `0`, означает, что хранилище не удалось спросить. Это сбой по вине платформы, и агент пробует снова.

У программы есть 10 секунд, но не больше, чем осталось от времени на подготовку попытки, а это по умолчанию 8 с. Ответить она может не больше чем 1 МиБ. То, что она пишет в стандартный поток ошибок, отбрасывается, поэтому, чтобы понять причину сбоя, запустите ее вручную.

Программа получает то же окружение, что и задачи. Токен в переменной вроде `VAULT_TOKEN` достался бы каждой задаче. Токен в файле тоже может прочитать любая задача, потому что все работают от одного пользователя. До чего дотягивается программа, до того дотянется и задача, если их не различает что-то кроме пользователя.

### Когда хранилище недоступно

Пока хранилище недоступно, агент спрашивает снова: через четверть секунды, затем через полсекунды, затем каждую секунду, до конца времени на подготовку попытки: 8 с, если `OSTRO_ACCEPT_MS` не задает другое. Только тогда попытка завершается ошибкой по вине платформы. Всего платформа пробует три раза. Так что задача переживет отсутствие хранилища в течение примерно 20 с, а при более долгом завершится ошибкой.

Это так, когда включена возможность `failure-cause`. Без нее неудачная попытка расходует собственные попытки задачи, а она одна, если `retry` не задает другое.

## Включить в кластере

Действуйте по порядку:

1. Обновите все серверы и всех агентов, а также пакет `ostro` на воркерах и на машине, где компилируете.
2. Задайте `OSTRO_SECRETS` и значения каждому агенту тех пулов, где выполняются такие потоки, и перезапустите его. [Перезапуск завершает задачи, которые выполняет агент](/ru/learn/agents#остановка-задачи).
3. Включите возможности, один раз на весь кластер.
4. Скомпилируйте и опубликуйте потоки.

```sh
ostro-server enable-feature failure-cause
ostro-server enable-feature secrets
```

::: warning Внимание
Выключить возможность нельзя. После включения серверы нельзя откатить на сборку, которая ее не знает.
:::

```sh
python -m ostro compile orders --image DIGEST --pool default --out out
ostro-server put-flow out/orders.json
```

Агент без `OSTRO_SECRETS` не берет задачу, которая объявляет секреты. Задача ждет агента своего пула, у которого эта настройка есть. Консоль показывает, почему задача ждет, и называет `OSTRO_SECRETS`.

## Отдать секреты команде

[Задача-команда](/ru/guides/command-tasks) объявляет секреты так же, через `container(..., secrets=[...])`:

```python
from ostro import container, flow

fetch_orders = container(
    command=["fetch-orders.sh"], inputs={}, secrets=["api_token"], name="fetch_orders"
)


@flow(namespace="shop")
def fetch() -> None:
    fetch_orders()
```

Значения в переменных команда не получает. `OSTRO_SECRETS_IN` называет каталог, в котором на каждый секрет есть файл с его именем. В файле только текст секрета и ничего после него, прочитать его может только пользователь задачи, а удаляется файл вместе с концом попытки.

Здесь секрет `api_token` — это токен. Скрипт передает его `curl` через стандартный ввод, поэтому токен не попадает в командную строку:

```sh
#!/bin/sh
# Asks for the orders with the token in the secret `api_token`.
set -eu
curl --fail --silent --show-error --config - https://api.example.com/orders <<END
header = "Authorization: Bearer $(cat "$OSTRO_SECRETS_IN/api_token")"
END
```

Не кладите значение в переменную или в аргумент программы, которую запускаете. И то и другое видно остальным процессам того же пользователя.

SDK для Rust и Go объявлять секреты не умеют.

## Проверить поток на выдуманных секретах

[`ostro.testing.run`](/ru/reference/testing) принимает секреты пространства имен потока в `secrets`. Настоящие настройки он не читает никогда, в том числе когда вы ничего не передали. Сохраните этот файл как `test_where.py`:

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

Передавайте выдуманные значения. То, что печатает задача, попадает в `run.text` как есть, а в логе кластера на этом месте было бы `***`. То же самое с `python -m ostro run`. В причинах ошибок `***` стоит и там и там.

У задачи, которую вызывают как обычную функцию, секретов нет: `ostro.secret` и `ostro.connection` вызывают там `LookupError`. Подмените ту из них, которую она вызывает, через `mock.patch`.

## Что скрывается

Агент на воркере ищет секреты попытки и пароль каждого из тех, что читаются как подключение. Находит он их как есть, в том виде, в каком их записывают средства JSON и `repr()` в Python, и в процентной кодировке.

| Где | Что происходит |
| --- | --- |
| сохраненный лог попытки | каждое заменяется на `***`, в том числе то, что печатает команда или библиотека |
| причина ошибки | каждое заменяется на `***` |
| результат, в котором есть такое значение | задача завершается ошибкой и не повторяется. То, что задача вернула, хранится в истории |

Не скрывается вот что:

- Значение короче 6 символов или такой короткий пароль. Агент один раз пишет об этом в свой лог, называя секрет.
- Остальные части подключения по отдельности: хост, логин, ключ из `extra`. Токен, который нельзя показывать, сделайте отдельным секретом.
- Значение, записанное иначе: в base64, с `+` вместо пробела, по кускам или одной строкой из многострочного значения.
- Содержимое результата по ссылке. Агент его не читает.
- Параметры запусков и ваш исходный код. Не записывайте значения ни туда, ни туда.
- То, что задача пишет куда-то еще: в файл или в другую систему.

На диске воркера лог выполняющейся попытки лежит так, как его написала задача, пока попытка не закончится и лог не сохранится. Без объектного хранилища и при `OSTRO_KEEP_LOGS` такие файлы остаются. Остаются и еще два: лог, место которого потерялось при падении машины, в каталоге `broken`, и то, что попало в общий файл `processes`, когда файл самой попытки не открылся. Файлы секретов команды лежат там, пока она работает. Если воркер был отрезан, они остаются до запуска следующего раннера. Если ничто из этого не должно попасть на диск, держите `OSTRO_AGENT_DIR` на диске в памяти.

У перезапущенного агента значений нет, поэтому остаток лога попытки с секретами он не отправляет.

## От чего это не защищает

Все задачи агента работают от одного пользователя. Враждебная задача может:

- прочитать все файлы источника `file`, переменные init-процесса при `env` и спросить то же, что спрашивает программа `exec`;
- прочитать секреты задачи, работающей рядом: файлы команды, то, что эта задача напечатала, пока это не сохранено, а там, где система позволяет одному процессу трассировать другой, и ее память;
- отправить свой секрет наружу в таком виде, который не ищут.

Первые два пункта закрыл бы только другой пользователь или контейнер для каждой задачи, а этого [пока нет](/ru/internals/not-built). Третий не закрывает ничто.

Тот, кто может публиковать поток в пространстве имен, может прочитать его секреты. Прав на секреты по потокам или по людям нет. Значения не передаются между агентами и серверами. Передаются имена, и этот трафик [не шифруется](/ru/internals/not-built).

## Когда что-то пошло не так

Причина ошибки у задачи есть только тогда, когда включена возможность `failure-cause`.

| Сообщение | Что делать |
| --- | --- |
| `the name of a secret must be 1 to 64 of …`, ``secret `x` is named twice``, `declares N secrets; a task may have 32` | исправьте `secrets` задачи и скомпилируйте снова |
| ``LocalError: `X` is not the name of a secret …`` от набора для тестов | исправьте ключ в `secrets` |
| `the feature secrets is not enabled on this cluster` | выполните `ostro-server enable-feature secrets` |
| `a task declares secrets, so the namespace must be …` | переименуйте пространство имен потока |
| `Needs the feature secrets, which no agent of pool … has, of … connected. An agent has it once OSTRO_SECRETS is set there.`, в консоли | задайте `OSTRO_SECRETS` агенту этого пула. Если она задана, обновите пакет `ostro`, с которым работает раннер агента |
| ``OSTRO_SECRETS is `env`, `file`, `exec` or not set, not …``, `OSTRO_SECRETS=file needs OSTRO_SECRETS_DIR, an absolute path`, `OSTRO_SECRETS_DIR: … is not a directory` и то же для `exec` | агент не запустился: исправьте настройку, которую он называет |
| ``the task does not declare the secret `x` `` | добавьте имя в `secrets` задачи |
| `… is available only inside a running task` | читайте секрет внутри задачи, а не на верхнем уровне модуля |
| ``the secret `x` is not a connection: …`` | запишите его как URI или объект JSON. В URI специальные символы кодируйте через `%` |
| ``namespace `n` has no secret `x` `` | добавьте секрет в пространстве имен потока. При `file` проверьте путь и монтирование. Не повторяется: запросите новый запуск |
| `… is longer than 65536 bytes`, `… is not text in UTF-8`, `… is not a file` | исправьте значение |
| `… is a link to another file, and only those that a Kubernetes volume makes are followed` | положите туда сам файл |
| `the variable … of the agent is meant for more than one secret …`, `… cannot be told from another one by the name of a variable` | переименуйте секрет или пространство имен либо возьмите другой источник |
| ``output `return` holds the secret `x` or its password …`` | возвращайте то, ради чего задаче был нужен секрет, а не сам секрет |
| ``cannot read secret `x` of namespace `n`: …``, `cannot read … OSTRO_SECRETS_DIR is not there …` | проверьте каталог и монтирование на воркере |
| `cannot read … the program that OSTRO_SECRETS_EXEC names …` | запустите программу вручную с теми же входными данными. Проверьте, что она исполняемая, отвечает вовремя и завершается с кодом `0` |
| `…; it was asked again for 8000 ms` после одного из двух сообщений выше | хранилище было недоступно все это время. Число — это `OSTRO_ACCEPT_MS` |
| ``the secrets of namespace `n` (…) were not there in 8000 ms`` | хранилище слишком медленное: выясните почему |
| `[the agent ended before the rest of this log was sent: it was not kept, as it may hold a secret]` | агента перезапустили во время задачи или после нее. Делать ничего не нужно |

Настройки перечислены на странице [«Настройки»](/ru/reference/settings#ostro-secrets), а имена SDK — в [справочнике SDK](/ru/reference/sdk#secret). Решение записано в `docs/adr/0037-secrets-for-tasks.md`.
