---
title: Набор для тестов
description: Все публичные имена ostro.testing, который по-настоящему выполняет поток внутри теста и сообщает, чем все закончилось.
---

# Набор для тестов

`ostro.testing` выполняет поток один раз внутри теста, с теми же ядром и воркером, что в кластере: они поднимаются для этого запуска и исчезают после него. Это [`python -m ostro run`](/ru/reference/cli#run) в виде функции. Нужны программы `ostro-server` и `ostro-agent` в каталоге, который называет [`OSTRO_BIN`](/ru/reference/settings#ostro-bin), или в `PATH`; ни Postgres, ни объектное хранилище не нужны. По шагам это разобрано на странице [«Протестировать поток»](/ru/guides/test-a-flow).

```python
from ostro import testing
```

Он экспортирует четыре имени: [run](#run), [Run](#run-class), [Outcome](#outcome) и [LocalError](#localerror).

::: warning Внимание
Побочные эффекты настоящие. Задачи выполняются с вашими файлами, окружением и учетными данными, и то, что они записали, остается.
:::

Задачи выполняются в других процессах, которые заново импортируют модуль потока. Это ограничивает то, что может тест:

- Поток должен находиться на верхнем уровне модуля, у которого есть имя. Потоки, объявленные в самом файле тестов, работают. Поток в скрипте, с которым запущен Python, или созданный внутри функции — нет.
- `mock.patch` до задачи не дотягивается, а файлы, параметры и переменные окружения дотягиваются. Из переменных `OSTRO_` до нее доходит только `OSTRO_COMMANDS`.
- Переданное задачами по ссылке исчезает вместе с запуском, поэтому `run` заранее читает это в память.
- Вызывайте `run` внутри теста. На верхнем уровне модуля самого потока он запустил бы себя снова.

## run

```python
def run(
    flow: Flow[..., object] | str,
    *,
    params: Mapping[str, object] | None = None,
    partition: str | None = None,
    secrets: Mapping[str, str] | None = None,
    timeout: float = 60.0,
) -> Run
```

Выполняет `flow` один раз и возвращается, когда запуск окончен. Запуск, завершившийся ошибкой, — не ошибка вызова: смотрите [`Run.end`](#run-class).

| Параметр | По умолчанию | Что означает |
| --- | --- | --- |
| `flow` | обязателен | Декорированный поток или `"MODULE:FLOW"`. Без `:FLOW` берется поток, названный так же, как последняя часть имени модуля. |
| `params` | `None` | Параметры запуска в виде значений Python, например `date` или датакласса. `Run.text` показывает только их имена. |
| `partition` | `None` | Время по расписанию потока, например `"2026-12-17T06:00:00Z"`, или дата, на которую по расписанию приходится ровно одно такое время. |
| `secrets` | `None` | [Секреты](/ru/guides/secrets-and-connections) пространства имен потока по именам: `{"crm": "..."}`. Задача, объявившая секрет, которого здесь нет, завершается ошибкой. Настоящие настройки не читаются никогда. Передавайте выдуманные значения: `Run.text` показывает напечатанное задачей как есть. |
| `timeout` | `60.0` | Секунды, включая компиляцию, после которых запуск отменяется. |

Когда время выходит, запуск отменяется, и после того, как закончатся его задачи, `run` вызывает `TimeoutError` с последними 200 строками текста. Задачам дается 10 с на завершение, после чего их принудительно завершают, поэтому вызов может занять на столько дольше, а в самом худшем случае — на несколько минут. Пауза между попытками задачи тоже входит в это время: задайте проверяемой задаче короткую задержку [`Retry`](/ru/reference/sdk#retry). Запуск, который закончился сам, пока его отменяли, возвращается таким, каким закончился.

Функция вызывает [`LocalError`](#localerror), когда запуска не было или проследить за ним не удалось. В главном треде сигнал, например от Ctrl-C, отменяет запуск, а затем делает то, что сделал бы без `run`.

Поток ниже — это `orders` из `examples/demo.py`, этот каталог должен быть в `PYTHONPATH`.

```python
import unittest
from datetime import date
from decimal import Decimal

import demo
from ostro import testing


class Orders(unittest.TestCase):
    def test_the_total_is_of_all_rows(self):
        day = date(2026, 12, 17)
        run = testing.run(demo.orders, params={"day": day, "n": 2}, timeout=30)
        self.assertEqual(run.end, "succeeded", run.text)
        self.assertEqual(run.tasks["order_total"].output, Decimal("0.25"))
```

Локальный запуск отличается от кластера. Все [возможности](/ru/reference/facts#featureenabled) включены, воркер один, с местом на 16 задач, а значения по ссылке — это файлы на вашей машине. Машина настоящего воркера, ее ограничения и потерянные воркеры не моделируются. Подробнее: [«Запуски и попытки»](/ru/learn/runs-and-attempts).

## Run {#run-class}

```python
@dataclass(frozen=True)
class Run:
    end: str
    tasks: dict[str, Outcome]
    path: list[str]
    text: str
    facts: list[Fact]
```

Законченный запуск.

| Поле | Что содержит |
| --- | --- |
| `end` | `"succeeded"`, `"failed"` или `"cancelled"`. |
| `tasks` | [`Outcome`](#outcome) каждой задачи, по идентификаторам, в порядке потока. |
| `path` | Что происходило с задачами, по порядку: `"a#1 started"`, `"a#1 failed"`, `"a#2 succeeded"`, `"b skipped"`. Слова такие: `started`, `succeeded`, `failed`, `skipped` и `cancelled`. |
| `text` | То, что напечатала бы команда: не больше последних 4&nbsp;000&nbsp;000 символов, целыми строками. Если это не все, первая строка говорит, сколько строк опущено. |
| `facts` | Все [факты](/ru/reference/facts), зафиксированные ядром, в виде словарей, по порядку. |

`text` и `facts` не входят в `repr` объекта. Задачи, которые выполняются параллельно, идут в любом порядке, поэтому сравнивайте `path` целиком, только если каждая задача ждет предыдущую.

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


class Retried(unittest.TestCase):
    def test_the_path_has_two_attempts(self):
        run = testing.run(retried)
        self.assertEqual(run.end, "succeeded", run.text)
        steps = ["flaky#1 started", "flaky#1 failed", "flaky#2 started", "flaky#2 succeeded"]
        self.assertEqual(run.path, steps)
```

Подробнее: [«Запуски и попытки»](/ru/learn/runs-and-attempts).

## Outcome

```python
@dataclass(frozen=True)
class Outcome:
    state: str
    attempts: int
    reason: str | None
    cause: str | None
    printed: list[str]

    @property
    def output(self) -> Any
```

Чем закончилась одна задача.

| Поле | Что содержит |
| --- | --- |
| `state` | `"succeeded"`, `"failed"`, `"skipped"` или `"cancelled"`; иначе `"unfinished"`. |
| `attempts` | Сколько попыток получила задача. `0`, если ни одной. |
| `reason` | Почему не удалась последняя неудачная попытка, даже если более поздняя прошла успешно. У пропущенной задачи — `"upstream_failed"` или `"not_taken"`, когда задачи перед ней не выполнили ее правило. У попытки, которую ядро списало, — `"the worker stopped renewing it"`. |
| `cause` | `"user"` — сбой самой задачи, `"infra"` — сбой воркера, иначе `None`. |
| `printed` | Строки, напечатанные всеми ее попытками, по порядку; управляющие символы записаны в явном виде. Строка в 64 КиБ и длиннее может прийти частями. |

`output` — это то, что вернула задача, в объявленном ею типе: `None`, если она ничего не возвращает, и список строк, если возвращает таблицу. Он создается заново при каждом обращении.

| `output` вызывает | Когда |
| --- | --- |
| `LookupError` | Задача не прошла успешно. Или ее значение по ссылке не прочитано: файла не было или у него другой размер, отмененного запуска не дождались, или значения этого запуска превысили 64 МиБ. |
| `ValueError` | Значение не подходит под тип, что бывает, например, со значением задачи-команды. |
| исключение самого импорта | Поток задан по имени, а его модуль нельзя импортировать в этом процессе. |

`run` читает значения по ссылке одного запуска в том порядке, в котором задачи успешно завершались, всего до 64 МиБ, и пропускает каждое, которое вышло бы за этот предел. На сам запуск это не влияет.

С потоком `retried` из примера выше:

```python
class RetriedOutcome(unittest.TestCase):
    def test_the_reason_is_that_of_the_first_attempt(self):
        outcome = testing.run(retried).tasks["flaky"]
        self.assertEqual((outcome.state, outcome.attempts, outcome.output), ("succeeded", 2, 2))
        self.assertEqual(outcome.cause, "user")
        self.assertEqual(outcome.reason, "RuntimeError: the first attempt fails on purpose")
```

Подробнее: [«Запуски и попытки»](/ru/learn/runs-and-attempts).

## LocalError

```python
class LocalError(Exception)
```

Запуска не было, или проследить за ним до конца не удалось. Текст предназначен для чтения человеком. Исключение возникает, когда:

- `ostro-server` или `ostro-agent` не найдены; в тексте сказано, как их собрать;
- для запуска нельзя создать каталог, или путь временного каталога слишком длинен или содержит запятую; это можно изменить через `TMPDIR`;
- поток находится в выполняемом скрипте;
- модуль не компилируется или в нем нет потока с таким именем;
- параметр не представим в JSON, содержит целое число, не помещающееся в 64 бита со знаком, или отклонен ядром, как отклоняется пропущенный;
- `partition` задана для потока без расписания или не называет никакого времени по его расписанию;
- ядро или воркер завершились раньше, чем запуск.

Если запуск успел что-то напечатать, к исключению добавляется примечание с последними 200 строками.

Этому скрипту программы не нужны, потому что отказ происходит раньше.

```python
from ostro import flow, testing


@flow(namespace="examples")
def here() -> None:
    pass


try:
    testing.run(here)
except testing.LocalError as error:
    print(error)
```

```text
the flow `here` is in the script being run, which the processes of the run cannot import. Start the tests with `python -m unittest`, or put the flow in another module
```

Подробнее: [«Протестировать поток»](/ru/guides/test-a-flow).
