---
title: Протестировать поток
description: Выполните поток по-настоящему внутри модульного теста с ostro.testing и проверьте одну задачу как обычную функцию.
---

# Протестировать поток

`ostro.testing.run` выполняет поток один раз внутри теста и возвращает то, чем все закончилось. Функция поднимает то же ядро и тот же воркер, что и в кластере, а журнал ядро держит в памяти. После запуска ни ядра, ни воркера не остается. Ни Postgres, ни объектное хранилище, ни кластер не нужны.

::: info Примечание
%product% — ранний прототип, пользоваться им пока нельзя.
:::

## Собрать то, что нужно для запуска

Запуску нужны Python 3.12 и две программы, `ostro-server` и `ostro-agent`, в `PATH` или в каталоге, который указан в `OSTRO_BIN`. В рабочей копии репозитория:

```sh
cargo build -p ostro-server -p ostro-agent
(cd python && uv sync --locked) && . python/.venv/bin/activate
export OSTRO_BIN=$PWD/target/debug PYTHONPATH=$PWD/python:$PWD/examples
```

Без этих программ `testing.run` вызывает `LocalError`, где сказано, как их собрать. Тест при этом не пропускается: пропущенный тест не считается пройденным.

## Протестировать запуск целиком

Поток `orders` из `examples/demo.py` пишет `n` строк в таблицу и складывает их суммы. Сохраните этот файл как `test_orders.py`:

```python
import unittest
from datetime import date
from decimal import Decimal
from unittest import mock

import demo
import ostro
from ostro import testing


class Orders(unittest.TestCase):
    def test_the_total_is_of_all_rows(self):
        day = date(2026, 12, 17)
        run = testing.run(demo.orders, params={"day": day, "n": 2}, timeout=30)
        self.assertEqual(run.end, "succeeded", run.text)
        rows = [demo.Order(0, day, Decimal("0")), demo.Order(1, day, Decimal("0.25"))]
        self.assertEqual(run.tasks["extract_orders"].output, rows)
        self.assertEqual(run.tasks["order_total"].output, Decimal("0.25"))
        self.assertIn("order_total = 0.25", run.tasks["order_total"].printed[0])
        steps = ["extract_orders#1 started", "extract_orders#1 succeeded"]
        steps += ["order_total#1 started", "order_total#1 succeeded"]
        self.assertEqual(run.path, steps)

    def test_the_second_attempt_adds_one(self):
        attempt = ostro.Context(attempt=2, idempotency_key="k", partition=None, params={})
        with mock.patch("ostro.context", return_value=attempt):
            self.assertEqual(demo.flaky(6), 7)
```

Запустите его из каталога, в котором лежит файл:

```sh
python -m unittest test_orders
```

Первый тест — это настоящий запуск. Из результата он читает вот что:

| Имя | Что в нем |
| --- | --- |
| `run.end` | `"succeeded"`, `"failed"` или `"cancelled"`. Запуск, завершившийся ошибкой, исключения не вызывает, поэтому сначала проверяйте это поле |
| `run.tasks[name]` | состояние задачи, ее попытки, причина, виновная сторона, напечатанные строки и результат. У результата тот тип, который объявляет задача, а таблица — это список строк |
| `run.path` | шаги запуска, например `order_total#1 started` |
| `run.text` | то, что напечатала бы команда `python -m ostro run`. Передайте его как сообщение первой проверки, и тогда упавший тест покажет запуск |

Все поля перечислены в [справочнике набора для тестов](/ru/reference/testing).

## Протестировать одну задачу без запуска

Второй тест вызывает задачу вне потока. Там вызывается сама ее функция: ни ядра, ни повторов, ни тайм-аута, ни проверки типов. Ни одна из двух программ ему не нужна.

- Подставить нужно только `ostro.context()`, как это делает тест с помощью `mock.patch`. Если в модуле написано `from ostro import context`, подменяйте имя в этом модуле.
- Таблица, которую задача возвращает, — это то, что вернула функция, например генератор. Для таблицы, которую она принимает, подойдет список.
- Задача-команда выполняется только внутри потока.

## Проверить, что происходит при ошибке задачи

В файле с тестами могут быть свои потоки на верхнем уровне файла. Сохраните этот файл как `test_failures.py`:

```python
import unittest
from datetime import timedelta

import ostro
from ostro import Retry, flow, task, testing


@task(retry=Retry(max_attempts=2, delay=timedelta(milliseconds=200)))
def flaky() -> int:
    attempt = ostro.context().attempt
    print(f"attempt {attempt}")
    if attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return attempt


@flow(namespace="test")
def retried() -> None:
    flaky()


@task
def breaks() -> int:
    raise ValueError("broken on purpose")


@task
def never(n: int) -> None:
    print(n)


@flow(namespace="test")
def broken() -> None:
    never(breaks())


class Failures(unittest.TestCase):
    def test_a_retry_has_two_attempts_and_the_reason_of_the_first(self):
        run = testing.run(retried)
        self.assertEqual(run.end, "succeeded", run.text)
        outcome = run.tasks["flaky"]
        self.assertEqual((outcome.state, outcome.attempts, outcome.output), ("succeeded", 2, 2))
        reason = "RuntimeError: the first attempt fails on purpose"
        self.assertEqual((outcome.reason, outcome.cause), (reason, "user"))
        steps = ["flaky#1 started", "flaky#1 failed", "flaky#2 started", "flaky#2 succeeded"]
        self.assertEqual(run.path, steps)

    def test_what_comes_after_a_failure_is_skipped(self):
        run = testing.run(broken)
        self.assertEqual(run.end, "failed", run.text)
        self.assertEqual(run.path, ["breaks#1 started", "breaks#1 failed", "never skipped"])
        self.assertEqual(run.tasks["breaks"].reason, "ValueError: broken on purpose")
        never_ran = run.tasks["never"]
        self.assertEqual((never_ran.state, never_ran.attempts), ("skipped", 0))
        self.assertEqual(never_ran.reason, "upstream_failed")
        with self.assertRaisesRegex(LookupError, "`breaks` has no output: failed, ValueError"):
            _ = run.tasks["breaks"].output
```

```sh
python -m unittest test_failures
```

`reason` и `cause` относятся к последней неудачной попытке, даже если более поздняя прошла успешно. `cause` равно `"user"`, если виновата сама задача, `"infra"`, если воркер, и `None`, если это не записано. У пропущенной задачи нет ни одной попытки, и чтение ее результата вызывает `LookupError`.

Перед повтором пауза такая же, как в кластере, — минута, если в задаче не сказано иное, — и это ожидание входит во время, отведенное тесту. Задаче, которую вы тестируете, задавайте короткую паузу.

## Ограничить время теста

`timeout` равен 60 с, если не указать другое, и компиляция в него входит. Когда это время проходит, запуск отменяется, а `testing.run` вызывает `TimeoutError` с последними 200 строками текста. Тайм-аут ограничивает запуск, а не вызов. Вызов все равно ждет, пока завершатся задачи: еще 10 с для той, что не реагирует на сигнал, и дольше, если воркер или ядро приходится принудительно завершать.

## Что задача видит из вашего теста

Задачи выполняются в других процессах, и те импортируют модуль потока заново.

- Файлы, параметры и переменные окружения до задачи доходят. Из переменных `OSTRO_*` доходит только `OSTRO_COMMANDS`: она нужна потоку с [задачами-командами](/ru/guides/command-tasks).
- `mock.patch` из теста на задачу не действует.
- Секреты задачи — те, что вы передали `testing.run` в `secrets`, и никогда не настоящие. См. [«Секреты и подключения»](/ru/guides/secrets-and-connections#проверить-поток-на-выдуманных-секретах).
- Поток должен быть объявлен на верхнем уровне модуля. Поток, созданный внутри функции или в скрипте, с которым запустили Python, не принимается.
- Вызывайте `run` внутри теста. На верхнем уровне модуля самого потока такой вызов запускал бы себя снова.

::: warning Внимание
Побочные эффекты настоящие. Задачи работают от вашего имени, с вашими файлами, окружением и учетными данными, и то, что задача записала, никто не отменит. Отведите ей собственный каталог теста.
:::

## Писать проверки, которые не подведут

- Параллельные задачи стартуют и завершаются в любом порядке. Сравнивайте весь `path` целиком, только если каждая задача ждет предыдущую. Иначе сравнивайте шаги одной задачи: `[step for step in run.path if step.startswith("total#")]`.
- То, что сохраняется от запуска, ограничено: последние 4&nbsp;000&nbsp;000 символов текста и всего 64 МиБ значений, переданных по ссылке. Если значение в этот объем не вошло, чтение такого результата вызывает `LookupError`. На сам запуск это не влияет.

## Чего тест не показывает

Тест выполняется на одной машине. Он не показывает:

- машину самих воркеров: ее Python, пакеты, систему и список программ;
- модули, с которыми был запущен раннер воркеров;
- лимиты такими, какими их задал оператор, и другие запуски рядом с этим;
- потерю воркеров и смену лидера;
- бакет. Значения, переданные по ссылке, — это файлы в каталоге запуска, и задача может найти их и изменить.

В тесте включены все возможности ядра, а в кластере — только те, что включили его операторы. У задачи нет терминала, поэтому `breakpoint()` завершает ее ошибкой.
