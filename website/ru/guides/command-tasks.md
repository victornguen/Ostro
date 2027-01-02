---
title: Задачи-команды
description: Сделайте задачей программу на любом языке. Входные данные она получает файлами, а результаты называет в манифесте.
---

# Задачи-команды

Скомпилированный бинарный файл или shell-скрипт может быть задачей потока. Входные данные он получает файлами, а результаты называет в файле-манифесте. %product% — ранний прототип, пользоваться им пока нельзя.

Чтобы написать весь поток на Rust или Go, см. [«Написать поток на Rust или Go»](/ru/guides/rust-and-go). Файлы с входными данными и манифест SDK берет на себя.

## Написать программу

Вот обертка `examples/add-one.sh`. Она читает число `n` и отвечает числом на единицу больше:

```sh
#!/bin/sh
# An example command task: it reads the number `n` it is given and answers with one more, with nothing beyond the shell,
# `cat` and `printf`.
set -eu
n=$(cat "$OSTRO_IN/n.json")
case $n in
'' | *[!0-9-]*)
    # Shell arithmetic would evaluate whatever else the file held.
    echo "add-one.sh: not a whole number: $n" >&2
    exit 1
    ;;
esac
sum=$((n + 1))
echo "add-one.sh: $n plus one is $sum"
printf '{"outputs": {"return": {"value": %s}}}\n' "$sum" >"$OSTRO_OUT/manifest.json"
```

Сделайте файл исполняемым. Входные данные приходят извне, поэтому проверяйте их, прежде чем использовать.

`examples/example-task` выполняет такую же работу на Rust.

## Попробовать вручную

Все соглашение состоит из обычных файлов и переменных, поэтому программу можно попробовать без %product%:

```sh
mkdir -p run/in run/out
echo 41 > run/in/n.json
OSTRO_IN=$PWD/run/in OSTRO_OUT=$PWD/run/out examples/add-one.sh
cat run/out/manifest.json
```

```text
add-one.sh: 41 plus one is 42
{"outputs": {"return": {"value": 42}}}
```

## Объявить ее в потоке

`container` делает из команды задачу. Вы задаете типы ее входов и ее единственного результата:

```python
from ostro import container

add_one = container(command=["add-one.sh"], inputs={"n": int}, output=int, name="add_one")
```

Вызывайте `add_one` в теле потока как любую задачу. Компилятор проверяет типы на каждой связи между задачами. Воркер запускает команду без оболочки. `container` принимает `retry`, `timeout`, `limits` и другие параметры задачи.

## Внести ее в список воркера

Воркер запускает только те программы, которые его оператор перечислил в `OSTRO_COMMANDS` у агента:

```sh
export OSTRO_COMMANDS="ostro-example-task add-one.sh"
```

Первое слово команды должно стоять в списке ровно в том виде, в каком оно записано в потоке. Программа должна быть на воркере, в `PATH` или по указанному пути, и там же должен быть Python для раннера. Почему так и почему оболочку или интерпретатор в список вносить нельзя никогда, объясняет страница [«Что выполняет воркер»](/ru/learn/what-a-worker-runs#программы-из-списка).

## Запустить на своей машине

В потоке `mixed` из `examples/demo.py` есть задачи на Python, программа на Rust и этот скрипт. Подготовьтесь, как в [быстром старте](/ru/quick-start), и выполните из корня репозитория:

```sh
cargo build -p ostro-example-task
export PATH="$PWD/examples:$PWD/target/debug:$PATH"
export OSTRO_COMMANDS="ostro-example-task add-one.sh"
python -m ostro run demo:mixed
```

Без списка первая же задача-команда завершается ошибкой, а задачи после нее пропускаются, как в этом выводе запуска:

```text
square#1 failed after 0.02 s: this worker does not run the program `ostro-example-task`: its operator lists the programs a task may run in OSTRO_COMMANDS
summary skipped: a task before it did not succeed
add_one skipped: a task before it did not succeed
```

## Что получает программа

Программа стартует в новом каталоге, отдельном для этой попытки, с такими переменными:

| Переменная | Что в ней |
| --- | --- |
| `OSTRO_IN` | Каталог со входными данными, по файлу на каждый вход. |
| `OSTRO_OUT` | Каталог для манифеста и файлов с результатами. |
| `OSTRO_ATTEMPT` | Номер попытки, начиная с 1. |
| `OSTRO_IDEMPOTENCY_KEY` | Один и тот же у всех попыток этой задачи в этом запуске. С ним запись вовне можно сделать безопасной для повтора. |
| `OSTRO_PARTITION` | Партиция запуска, если она есть. |
| `OSTRO_CONTRACT` | `1`, номер этого соглашения. Программа может отказаться работать с номером, которого не знает. |
| `OSTRO_SECRETS_IN` | Каталог с файлом на каждый [секрет](/ru/guides/secrets-and-connections#отдать-секреты-команде) задачи, если она их объявляет. |

Параметров запуска программа не получает. Передавайте ей то, что нужно, как входы.

## Передать таблицу через хранилище

Результат, объявленный как `Ref[...]`, передается файлом в `OSTRO_OUT`. Манифест называет этот файл и говорит, что в нем. Вот скрипт, который пишет числа от 1 до `n` в виде таблицы, по одному объекту JSON в строке:

```sh
#!/bin/sh
# Writes the numbers from 1 to n as a table: one JSON object a line.
set -eu
n=$(cat "$OSTRO_IN/n.json")
case $n in
'' | *[!0-9]*)
    echo "count-to.sh: not a whole number: $n" >&2
    exit 1
    ;;
esac
i=1
while [ "$i" -le "$n" ]; do
    printf '{"i": %s}\n' "$i"
    i=$((i + 1))
done >"$OSTRO_OUT/rows.jsonl"
schema='{"codec": "jsonl", "type": {"kind": "table", "columns": {"i": {"kind": "int"}}}}'
printf '{"outputs": {"return": {"file": "rows.jsonl", "schema": %s}}}\n' "$schema" >"$OSTRO_OUT/manifest.json"
```

Задача на Python читает ее так же, как любую [таблицу по ссылке](/ru/learn/data#значения-по-ссылке):

```python
from ostro import Ref, Schema, Table, container, flow, task


class Row(Schema):
    i: int


add_one = container(command=["add-one.sh"], inputs={"n": int}, output=int, name="add_one")
count_to = container(
    command=["count-to.sh"], inputs={"n": int}, output=Ref[Table[Row]], name="count_to"
)


@task
def total(rows: Ref[Table[Row]]) -> int:
    return sum(row.i for row in rows)


@flow(namespace="tutorial")
def counting(n: int = 7) -> None:
    total(count_to(add_one(n)))
```

Новый скрипт нужен воркеру так же, как `add-one.sh`. Сохраните его как `count-to.sh` в каталоге из `PATH`, сделайте исполняемым командой `chmod +x count-to.sh` и внесите в список:

```sh
export OSTRO_COMMANDS="add-one.sh count-to.sh"
```

В кластере для результата `Ref` нужно еще объектное хранилище, его задают [настройки `OSTRO_S3_*`](/ru/reference/settings) агента.

Читающий код на Python сверяет записанную вами схему со своим типом. У таблицы кодек `jsonl`, у любого другого значения `json`.

Для входа по ссылке в `in/x` лежат сохраненные байты, а в `in/x.ref.json` лежат `uri`, `version_id`, `checksum`, `size` и `schema`.

## Чем все заканчивается

Задача выполнена успешно, если программа завершилась с кодом 0 и ее манифест соответствует объявлению. Иначе попытка завершается ошибкой, как при исключении в Python, и повторяется так, как задано в вашем `retry`. Причиной становится код завершения или сигнал либо то, что не так с манифестом.

- Результат, передаваемый напрямую, имеет вид `{"value": ...}` и занимает не больше 4096 байт в JSON. Результат по ссылке имеет вид `{"file": ..., "schema": ...}`.
- Задаче без результата манифест не нужен.
- Файл за пределами `OSTRO_OUT` воркер не принимает, в том числе через ссылку.
- Воркер не проверяет типы результатов, переданных напрямую. Задача на Python, прочитавшая значение не того типа, завершится ошибкой.

::: warning Дождитесь конца, прежде чем выходить
Не выходите, пока все, что вы запустили, не закончит писать. Не посылайте сигнал всей группе процессов, как делает `trap 'kill 0' EXIT` в оболочке: это завершит и процесс, который выполняет вашу команду, и попытка завершится ошибкой.
:::

Задача-команда пока не может выполняться в собственном образе: поток, который его называет, компилируется, но воркер от задачи отказывается. Ограничений по процессору и памяти задача-команда не получает.
