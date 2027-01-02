---
title: Быстрый старт
description: Запустите один поток на своей машине одной командой, без Postgres и объектного хранилища.
---

# Быстрый старт

Вы одной командой запускаете на своей машине один поток, один раз, и читаете, что при этом происходит. Ни Postgres, ни объектное хранилище не нужны.

::: warning Ранний прототип
%product% — ранний прототип, пользоваться им пока нельзя. С его помощью можно познакомиться с устройством системы и попробовать потоки.
:::

## Что понадобится

- Linux или macOS.
- Копия репозитория.
- Rust 1.100 и `protoc`, чтобы собрать обе программы.
- Python 3.12 и `uv`, чтобы подготовить его окружение.

## Сборка и настройка

В корне репозитория:

```sh
cargo build -p ostro-server -p ostro-agent
(cd python && uv sync --locked) && . python/.venv/bin/activate
export OSTRO_BIN=$PWD/target/debug PYTHONPATH=$PWD/python:$PWD/examples
```

Первая строка собирает сервер и агент. `OSTRO_BIN` сообщает команде, где они лежат. Без этой переменной команда ищет их в `PATH`. `PYTHONPATH` позволяет импортировать SDK и потоки из примеров.

## Поток

Поток `chain` находится в файле `examples/demo.py`. Вот часть файла, которая относится к нему.

```python
@task
def double(n: int) -> int:
    _say(f"double({n})")
    return n * 2


@task(retry=Retry(max_attempts=2, delay=timedelta(seconds=1)))
def flaky(n: int) -> int:
    _say(f"flaky({n})")
    if ostro.context().attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return n + 1


@task(timeout=timedelta(minutes=10))
def slow(n: int, seconds: int) -> int:
    _say(f"slow({n}) sleeps {seconds} s")
    time.sleep(seconds)
    log.info("slept %s s", seconds)
    return n


@task
def total(a: int, b: int) -> int:
    _say(f"total({a}, {b}) = {a + b}")
    return a + b


@flow(namespace="demo")
def chain(n: int, seconds: int = 20) -> None:
    """n -> double -> flaky (fails once) -> slow; total adds double's value and slow's."""
    doubled = double(n)
    total(doubled, slow(flaky(doubled), seconds))
```

`_say` — вспомогательная функция из того же файла. Она печатает строку с ключом идемпотентности задачи и номером попытки.

## Запуск

```sh
python -m ostro run demo:chain --param n=3 --param seconds=1
```

`demo:chain` — это модуль и поток в нем. Каждый `--param` задает один параметр потока.

Ниже вывод одного такого запуска в том виде, в каком он был напечатан. Пути в трассировке сокращены до `...`.

```text
note: every feature of the core is on here; a cluster may have fewer
run of chain (local-1798589756810-74300): n=3, seconds=1; no partition
double#1 started
double#1 | [chain/local-1798589756810-74300/1/double attempt 1] double(3)
double#1 succeeded after 0.11 s: 6
flaky#1 started
flaky#1 | [chain/local-1798589756810-74300/1/flaky attempt 1] flaky(6)
flaky#1 | Traceback (most recent call last):
flaky#1 |   File ".../python/ostro/runner.py", line 457, in _run
flaky#1 |     value = fn(*bound.args, **bound.kwargs)
flaky#1 |             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
flaky#1 |   File ".../examples/demo.py", line 33, in flaky
flaky#1 |     raise RuntimeError("the first attempt fails on purpose")
flaky#1 | RuntimeError: the first attempt fails on purpose
flaky#1 failed after 0.12 s: RuntimeError: the first attempt fails on purpose; attempt 2 in 1.00 s
flaky#2 started
flaky#2 | [chain/local-1798589756810-74300/1/flaky attempt 2] flaky(6)
flaky#2 succeeded after 0.14 s: 7
slow#1 started
slow#1 | [chain/local-1798589756810-74300/1/slow attempt 1] slow(7) sleeps 1 s
slow#1 | 2026-12-30 03:16:00,019 INFO demo: slept 1 s
slow#1 succeeded after 1.15 s: 7
total#1 started
total#1 | [chain/local-1798589756810-74300/1/total attempt 1] total(6, 7) = 13
total#1 succeeded after 0.12 s: 13
run succeeded after 3.49 s: 4 succeeded
```

## Что означают строки

| Строка | Что означает |
| --- | --- |
| `note: ...` | О том, что может оказаться не так, как вы ожидаете. |
| `run of chain (...)` | Запуск создан. В скобках его ключ. Дальше идут его параметры и партиция. |
| `flaky#1 started` | Попытка 1 задачи `flaky` началась. |
| `flaky#1 \| ...` | Что напечатала эта попытка, вместе с трассировкой, если было исключение. |
| `flaky#1 failed after 0.12 s: ...; attempt 2 in 1.00 s` | Попытка завершилась ошибкой: указаны причина и то, через сколько начнется следующая. |
| `flaky#2 succeeded after 0.14 s: 7` | Попытка завершилась успешно. После последнего двоеточия — значение, которое вернула задача. |
| `run succeeded after 3.49 s: 4 succeeded` | Запуск закончился. Числа показывают, чем закончились его задачи. |

Значение, переданное по ссылке, показано как `a reference to N bytes`. Код завершения равен 0, только если запуск прошел успешно. Опции и остальные коды завершения описаны на странице [«Командная строка»](/ru/reference/cli).

## Запуск с ошибкой

Поток `mixed` из того же файла запускает еще и две программы. Этот его запуск провалился с кодом завершения 1: воркеру не дали список программ, которые ему можно запускать.

```sh
python -m ostro run demo:mixed --param n=2
```

```text
note: every feature of the core is on here; a cluster may have fewer
run of mixed (local-1798589760680-74717): n=2; no partition
double#1 started
double#1 | [mixed/local-1798589760680-74717/1/double attempt 1] double(2)
double#1 succeeded after 0.11 s: 4
square#1 started
square#1 failed after 0.02 s: this worker does not run the program `ostro-example-task`: its operator lists the programs a task may run in OSTRO_COMMANDS
summary skipped: a task before it did not succeed
add_one skipped: a task before it did not succeed
run failed after 0.31 s: 1 succeeded, 1 failed, 2 skipped
```

Задачи, которые идут после проваленной, пропускаются. О списке программ рассказано на странице [«Задачи-команды»](/ru/guides/command-tasks).

## Что было запущено

Команда компилирует модуль. Затем она запускает те же программы сервера и агента, что работают в кластере. Сервер держит журнал в памяти. Повторы, пропуски и тайм-ауты определяет тот же код, что и в кластере. Когда запуск завершается, команда останавливает обе программы и удаляет свой временный каталог. От запуска ничего не остается.

## Чего этот запуск не показывает

::: warning Побочные эффекты настоящие
Задачи выполняются от вашего имени, с вашими файлами, окружением и учетными данными. Все, что задача записывает, записывается по-настоящему. Из ваших переменных `OSTRO_*` сервер и агент, которые запускает команда, получают только `OSTRO_COMMANDS`.
:::

Локальный запуск отличается от кластера вот чем:

- **Другая машина.** У воркера свой Python, свои пакеты и свой список программ. Он выполняет только модули, загруженные его раннером, если только оператор не разрешил ему [выполнять опубликованный код](/ru/learn/what-a-worker-runs).
- **Другие запуски.** Никакой другой запуск не соперничает с вашим за лимит или за место на воркере. Емкость лимитов — та, что объявлена в модуле, а не та, что задал оператор.
- **Отказы системы.** Ни один воркер не теряется, и лидер не меняется.
- **Объектное хранилище.** Значения по ссылке здесь лежат в файлах. В кластере они хранятся в бакете, и задача получает URL одного объекта на 15 минут. От задачи, которая охотится за чужими объектами, это не защищает: она работает от имени пользователя агента, и если агента запустил init-процесс этого пользователя, как при `docker run --init`, она может прочитать секрет хранилища в окружении этого процесса. Это исправил бы запуск задач от имени другого пользователя, но он не реализован.
- **Те же возможности.** Здесь включены все [возможности](/ru/learn/leader-and-standbys#возможности-и-откат). В кластере есть только те, что включили его операторы.

У задачи нет терминала, поэтому на `breakpoint()` она завершается ошибкой. Повтора приходится ждать столько же, сколько в кластере: одну минуту, если в задаче не задана другая пауза.

## Что дальше

- [«Написать поток»](/ru/guides/write-a-flow): напишите свой.
- [«Протестировать поток»](/ru/guides/test-a-flow): проверьте его с набором для тестов.
- [«Потоки и задачи»](/ru/learn/flows-and-tasks): объяснение того, что вы запустили.
- [«Запустить локальный стек»](/ru/guides/local-stack): три сервера с Postgres.
