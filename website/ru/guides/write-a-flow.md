---
title: Написать поток
description: От пустого файла до скомпилированного потока с задачами, параметром, повтором и передачей результата дальше.
---

# Написать поток

Вы начинаете с пустого файла, а в конце получаете скомпилированное описание потока. Сервер не нужен. %product% — ранний прототип, пользоваться им пока нельзя.

## Прежде чем начать

Вам понадобятся репозиторий, Python 3.12 и `uv`. Выполните в корне репозитория:

```sh
(cd python && uv sync --locked) && . python/.venv/bin/activate
export PYTHONPATH=$PWD/python
```

Затем создайте отдельный каталог и работайте в нем.

## Одна задача, один поток

[Задача](/ru/learn/flows-and-tasks) — это функция с аннотациями типов. Поток — это функция, которая вызывает задачи. Поместите вот это в `squares.py`:

```python
from ostro import flow, task


@task
def numbers(n: int) -> list[int]:
    return list(range(1, n + 1))


@flow(namespace="tutorial")
def squares() -> None:
    numbers(3)
```

Скомпилируйте:

```sh
python -m ostro compile squares --image local --pool default --out out
```

Теперь в `out/` лежат `squares.json` (описание, которое выполняет кластер) и `limits.json`, а в `source/` — текст функции каждой задачи. `--pool` задает [пул](/ru/learn/agents#пул-и-свободные-места), агенты которого выполняют поток. `--image` задает имя кода, который есть на воркерах. На вашей машине подойдет любое имя.

## Передать результат дальше

Добавьте вторую задачу и отдайте ей то, что возвращает первая:

```python
@task
def total(values: list[int]) -> int:
    return sum(value * value for value in values)


@flow(namespace="tutorial")
def squares() -> None:
    total(numbers(3))
```

Передача результата и создает зависимость: `total` выполняется после `numbers`. Тело потока ничего не вычисляет. Оно выполняется один раз, при компиляции, и фиксирует, какая задача что читает. Сами [значения](/ru/learn/data) передаются, когда поток выполняется.

## Добавить параметр

Параметр функции потока — это параметр каждого запуска:

```python
@flow(namespace="tutorial")
def squares(n: int = 10) -> None:
    total(numbers(n))
```

Запуск, которому не передали `n`, получает 10. Параметр без значения по умолчанию передавать обязательно.

## Добавить повтор и закончить

Если не указать иное, у задачи одна попытка. Пусть у `total` их будет три, с паузой в десять секунд между ними. Еще добавьте задачу, которая сообщает результат за день. Вот весь файл:

```python
from datetime import date, timedelta

from ostro import Retry, flow, task


@task
def numbers(n: int) -> list[int]:
    return list(range(1, n + 1))


@task(retry=Retry(max_attempts=3, delay=timedelta(seconds=10)))
def total(values: list[int]) -> int:
    return sum(value * value for value in values)


@task
def report(day: date, result: int) -> None:
    print(f"{day}: {result}")


@flow(namespace="tutorial")
def squares(day: date, n: int = 10) -> None:
    report(day, total(numbers(n)))
```

Скомпилируйте его снова той же командой. Остальные параметры задачи перечислены в [справочнике SDK](/ru/reference/sdk).

## Доверить поиск ошибок компилятору

Компилятор проверяет по типам каждую связь. Замените тип параметра `total` на `list[str]`, скомпилируйте, и он сообщит:

```text
flow `squares`, task `total` (squares.py:23), parameter `values`: expects list[str] but task `numbers` gives list[int]: list item: expected str, got int
```

В теле потока у результата задачи еще нет значения. Поэтому `if total(numbers(n)) > 1:` не принимается:

```text
flow `squares` (squares.py:23): a comparison on a task's output or a flow parameter: it has no value while the flow is compiled. Branch and map blocks are not available yet. Compute it inside a task, which gets the value.
```

Пока есть хоть одна ошибка, ничего не записывается, а все ошибки компилятор сообщает вместе.

## Проверить задачу саму по себе

Вне потока задача — это обычная функция:

```sh
python -c 'import squares; print(squares.total(squares.numbers(3)))'
```

```text
14
```

## Что дальше

- Запустите поток на своей машине: `python -m ostro run squares:squares --param day=2026-12-17`. Для этого нужны две собранные программы, как в [быстром старте](/ru/quick-start).
- [«Протестировать поток»](/ru/guides/test-a-flow).
- [Опубликуйте его в кластере и запустите](/ru/guides/publish-and-run).
