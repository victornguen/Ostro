---
title: SDK
description: Все имена, которые экспортирует SDK для Python, с сигнатурами, параметрами, причинами отказа и примерами.
---

# SDK

Это справочник SDK для Python. Потоки можно писать и [на Rust или Go](/ru/guides/rust-and-go); эти два SDK описаны там и в файлах README в `sdk/rust` и `sdk/go`.

Пакет `ostro` экспортирует 20 имен, перечисленных ниже. Ему нужен Python 3.12.

Тело потока выполняется один раз, при компиляции потока. Вызов задачи в нем добавляет узел в граф и возвращает не значение, а дескриптор. Компилятор сообщает о проблемах потока все вместе, одним [CompileError](#compileerror). Но некоторые прерывают работу сразу: дескриптор, использованный как значение, останавливает тело потока на этом месте, а `daily()` и `container()` отклоняют неверный аргумент уже при импорте модуля. Это объяснено на странице [«Потоки и задачи»](/ru/learn/flows-and-tasks), а по шагам разобрано на странице [«Написать поток»](/ru/guides/write-a-flow).

| Группа | Имена |
| --- | --- |
| Потоки и задачи | [flow](#flow), [task](#task), [container](#container), [after](#after), [Retry](#retry), [Limit](#limit) |
| Типы | [Ref](#ref), [Schema](#schema), [Table](#table) |
| Расписания | [cron](#cron), [daily](#daily), [every](#every) |
| Внутри выполняющейся задачи | [context](#context), [Context](#context-class), [secret](#secret), [connection](#connection), [Connection](#connection-class) |
| Компиляция | [compile_flow](#compile_flow), [Compiled](#compiled), [CompileError](#compileerror) |

## flow

```python
def flow[**P, R](
    *,
    namespace: str,
    schedule: Schedule | None = None,
    max_active_runs: int = 16,
    max_active_tasks: int = 16,
    catch_up: CatchUp = "none",
) -> Callable[[Callable[P, R]], Flow[P, R]]
```

Делает функцию потоком. Идентификатор потока — имя функции. Поток, вызванный вне тела потока, выполняет свою функцию как обычный код на Python.

| Параметр | Тип | По умолчанию | Допустимо | Что означает |
| --- | --- | --- | --- | --- |
| `namespace` | `str` | обязателен | от 1 до 250 букв ASCII, цифр, `_`, `.` или `-`, но не `.` и не `..` | Часть пути, по которому сохраняются результаты и логи потока. |
| `schedule` | `cron()`, `daily()`, `every()` или `None` | `None` | одно из этого | Когда поток запускается сам. При `None` только по вашему запросу. |
| `max_active_runs` | `int` | `16` | от 1 до 4294967295 | Сколько запусков этого потока выполняется одновременно. Остальные ждут; первым начинается самый старый. |
| `max_active_tasks` | `int` | `16` | от 1 до 4294967295 | Сколько задач одного запуска могут одновременно занимать место на воркере. |
| `catch_up` | `"none"`, `"latest"` или `timedelta` | `"none"` | `timedelta` от 1 мс до десяти лет | Что происходит с временем по расписанию, которое прошло, пока его некому было обработать. |

`catch_up` определяет, что лидер делает с отставшим расписанием:

- При `"none"` запуск создается, только если после последнего обработанного наступило ровно одно время по расписанию. Если их два и больше, не выполняется ни одно, даже последнее.
- При `"latest"` создается один запуск, для последнего времени по расписанию.
- При `timedelta` создается по запуску для каждого времени по расписанию в этом окне перед текущим моментом, более старые отбрасываются.

Кластер знает поток по идентификатору. Два потока с одним идентификатором он считает одним потоком, какими бы ни были их пространства имен: публикация второго делает его новой версией первого.

Параметр потока передается по имени, и ему нужна аннотация типа. Он не может быть `*args`, `**kwargs`, только позиционным или `Ref`. Запуску по расписанию не передаются никакие параметры, поэтому у потока с расписанием каждому параметру нужно значение по умолчанию.

Отклоняется при компиляции:

- неверный идентификатор или пространство имен, параметр из перечисленных выше, значение по умолчанию, не подходящее под свой тип;
- поток, который вызывает поток: вложенных потоков нет;
- число, `catch_up` или расписание вне допустимых границ;
- больше 4000 задач;
- любое использование значения дескриптора в теле. Значения еще нет: блоков ветвления и map нет.

| В теле потока дескриптор нельзя использовать в | Что делать вместо этого |
| --- | --- |
| `if`, `while`, `and`, `or`, `not`, цикле `for`, распаковке, `len()`, `in` | объявите порядок выполнения в графе |
| `.attribute`, обращении по индексу, f-строке, `str()`, `int()`, `float()`, сравнении, арифметике | вычисляйте это внутри задачи |

Дескриптор внутри списка, словаря или записи тоже отклоняется: передавайте его отдельным аргументом.

```python
from ostro import flow, task


@task
def greet(name: str) -> None:
    print(f"hello {name}")


@flow(namespace="examples", max_active_runs=1)
def hello(name: str = "world") -> None:
    greet(name)
```

Подробнее: [«Потоки и задачи»](/ru/learn/flows-and-tasks).

## task

```python
@overload
def task[**P, R](fn: Callable[P, R], /) -> Task[P, R]
@overload
def task[**P, R](**options: Unpack[TaskOptions]) -> Callable[[Callable[P, R]], Task[P, R]]
```

Делает функцию задачей: `@task` или `@task(...)`. Внутри тела потока вызов добавляет узел в граф. В любом другом месте он выполняет функцию. Воркер выполняет только функции, объявленные задачами таким образом.

Идентификатором задачи служит имя функции. Следующие использования в потоке получают `name_2`, `name_3` в порядке вызовов, поэтому добавленный вызов переименовывает те, что идут после него. `.named("id")` дает использованию идентификатор, который не меняется.

Задача — это обычная функция на верхнем уровне модуля, который не запускают как скрипт. `async def` и генераторы отклоняются. Каждому параметру и возвращаемому значению нужна аннотация (`-> None`, если функция ничего не возвращает). `*args` и `**kwargs` отклоняются.

| Опция | Тип | По умолчанию | Допустимо | Что означает |
| --- | --- | --- | --- | --- |
| `retry` | [`Retry`](#retry) | `Retry()`, одна попытка | см. [Retry](#retry) | Повторяется ли неудачная попытка. |
| `limits` | список или кортеж из [`Limit`](#limit) или `Limit.use(n)` | нет | каждый лимит один раз | Емкость, которую задача занимает, пока занимает место на воркере. |
| `timeout` | `timedelta` или `None` | `None` | от 1 мс до десяти лет | Агент завершает попытку, которая работает дольше, и действует `retry`. Если включена `failure-cause`, причина звучит так: `it ran out of time: N ms`. Если время вышло раньше, чем агент записал старт попытки, код задачи не выполнялся: с включенной `failure-cause` это сбой платформы с причиной `its record was not written before it ran out of time: N ms`, а без нее расходуется одна из собственных попыток задачи. |
| `lease` | `timedelta` | 5 минут | от 1 мс до десяти лет | Сколько попытка продолжается, когда на ее продления не приходит ответа. |
| `rule` | `"all_success"`, `"all_done"` или `"any_failed"` | `"all_success"` | эти три | Когда задача готова, см. ниже. |
| `mode` | `"warm"` или `"pod"` | `"warm"` | эти два | Проверяется и записывается в скомпилированный поток. Ни на что не влияет. |
| `resources` | отображение со значениями JSON | `{}` | JSON | Проверяется и записывается в скомпилированный поток. Ни на что не влияет. |
| `secrets` | список или кортеж из `str` | нет | не больше 32 имен без повторов: от 1 до 64 символов из `a-z`, `0-9`, `_` и `-`, первый — буква | [Секреты](/ru/guides/secrets-and-connections), которые получает задача; читаются через [`secret`](#secret) или [`connection`](#connection). Нужны возможность `secrets` и агент с `OSTRO_SECRETS`. |

Аренда важна, когда пропадает связь или машина: см. [«Запуски и попытки»](/ru/learn/runs-and-attempts).

Перед задачей стоят те задачи, чей результат она получает, и те, что названы в [`after()`](#after). Задача, перед которой нет ни одной, готова, как только начинается ее запуск, каким бы ни было ее правило.

| `rule` | Готова, когда | Пропускается, когда |
| --- | --- | --- |
| `all_success` | все задачи перед ней выполнены успешно | одна из них провалилась, отменена или пропущена из-за сбоя (сразу); или все закончились, а одна из них пропущена по своему правилу |
| `all_done` | все задачи перед ней закончились, с любым исходом | никогда |
| `any_failed` | все задачи перед ней закончились, и одна из них провалилась или пропущена из-за сбоя | все закончились, и такой нет |

При `all_done` или `any_failed` задача перед ней могла закончиться без результата. Тогда на вход приходит null. В задаче на Python параметр с типом `T | None`, `dict`, `dict[str, Any]` или `dict[str, object]` получает `None`. При любом другом типе попытка завершается ошибкой, и при параметре `Ref[...]` тоже. [Задача-команда](#container) получает `null` в `x.json`.

Отклоняется при компиляции: неизвестная опция, опция неверного типа или вне допустимых границ, отсутствующая или неподдерживаемая аннотация, аргумент, не подходящий под свой параметр, две задачи с одним идентификатором и цикл.

```python
from datetime import timedelta

from ostro import Retry, flow, task


@task(retry=Retry(max_attempts=3, delay=timedelta(seconds=10)), timeout=timedelta(minutes=2))
def fetch() -> int:
    return 1


@task
def report(n: int) -> None:
    print(n)


@flow(namespace="examples")
def fetch_and_report() -> None:
    report(fetch())
    report.named("report_zero")(0)
```

### Типы параметров и результатов {#types-of-parameters-and-outputs}

| Аннотация | Примечание |
| --- | --- |
| `int`, `float`, `str`, `bool` | Целое число должно помещаться в 64 бита со знаком. |
| `date`, `datetime`, `Decimal` | Передаются в JSON текстом. |
| `Enum` | Его значениям нужно представление в JSON. |
| `dict`, `dict[str, T]` | Ключи — строки. |
| `list[T]` | |
| `T \| None` | Объединения двух и более типов, не считая `None`, не поддерживаются. |
| подкласс [`Schema`](#schema) или датакласс | Запись. Не может содержать саму себя. |
| [`Ref[T]`](#ref) | Только самым внешним. Значение лежит в объектном хранилище. |
| [`Table[Row]`](#table) | Строки. Используйте как `Ref[Table[Row]]`. |

`bytes` — имя типа, которое компилятор знает, но представления в JSON у него нет: напрямую он отклоняется при компиляции, а как `Ref[bytes]` компилируется и потом дает ошибку, когда задача выполняется. `Any` и `list` без параметра отклоняются.

Ребро графа проверяется по структуре. Читающему нужны только те поля, которые он называет. Значения enum у пишущего должны входить в значения читающего. `int` можно передать в `float`, `T` — в `T | None`, а что угодно — в `dict`. Других преобразований нет. Внутрь `dict` компилятор не заглядывает: значение, не подходящее под `dict[str, int]`, приводит к ошибке задачи, когда она выполняется. Константа, записанная в теле потока, проверяется по типу параметра.

Подробнее: [«Потоки и задачи»](/ru/learn/flows-and-tasks).

## container

```python
def container(
    *,
    command: Sequence[str],
    inputs: Mapping[str, object],
    output: object = None,
    image: str | None = None,
    name: str = "container",
    **options: Unpack[TaskOptions],
) -> Task[..., Any]
```

Задача, которая представляет собой программу на любом языке. Вопреки названию, никакой контейнер она не запускает: без `image` команда выполняется как процесс на воркере из пула потока.

| Параметр | Тип | По умолчанию | Что означает |
| --- | --- | --- | --- |
| `command` | непустой список строк | обязателен | Программа и ее аргументы. Оболочка их не читает. |
| `inputs` | отображение имени в тип | обязателен | Параметры задачи. Каждое имя должно быть именем, допустимым в Python. |
| `output` | тип или `None` | `None` | Тип единственного результата с именем `return`. При `None` результата нет. |
| `image` | непустая строка или `None` | `None` | Собственный образ. Такая задача компилируется, но не выполняется: для этого нужна среда выполнения контейнеров, а она не реализована. |
| `name` | `str` | `"container"` | Идентификатор задачи: `name`, `name_2` и так далее, если его не задает `.named()`. |
| `**options` | | | Опции [`task`](#task). |

Первое слово команды должно быть перечислено, в том же написании, в [`OSTRO_COMMANDS`](/ru/reference/settings#ostro-commands) воркера. Воркер, у которого его там нет, отклоняет задачу, и она завершается ошибкой без повтора.

Программа запускается в отдельном каталоге этой попытки, на стандартный ввод ничего не подается. Она наследует окружение агента, из которого удалены настройки хранилища и токена и все переменные, имя которых начинается с `OSTRO_SECRET`, и дополнительно получает эти переменные.

| Переменная | Что содержит |
| --- | --- |
| `OSTRO_CONTRACT` | Номер этого соглашения о файлах и переменных, `1`. |
| `OSTRO_IN` | Каталог со входными данными. |
| `OSTRO_OUT` | Каталог для результатов. |
| `OSTRO_ATTEMPT` | Номер попытки, начиная с 1. |
| `OSTRO_IDEMPOTENCY_KEY` | Один и тот же для всех попыток этой задачи в этом запуске. |
| `OSTRO_PARTITION` | Партиция запуска. Не задана, если у запуска ее нет. |
| `OSTRO_SECRETS_IN` | Каталог с файлом на каждый [секрет](/ru/guides/secrets-and-connections#отдать-секреты-команде) задачи. Не задана, если секретов задача не объявляет. |

| Файлы | Что в них |
| --- | --- |
| `$OSTRO_IN/x.json` | Значение входа `x`, когда оно передается напрямую. |
| `$OSTRO_IN/x` и `$OSTRO_IN/x.ref.json` | Для входа по ссылке: сохраненные байты и то, что о них известно. Таблица — это JSON lines. |
| `$OSTRO_OUT/manifest.json` | То, что программа записывает перед выходом, не больше 1 МиБ. |

Для результата, передаваемого напрямую, манифест — это `{"outputs": {"return": {"value": ...}}}`. Для результата `Ref[...]` это `{"outputs": {"return": {"file": "<a file under OSTRO_OUT>", "schema": {...}}}}`. Схема — это `{"codec": "json", "type": ...}` или `"jsonl"` для таблицы. Задача, которая читает результат, сверяет этот тип со своим параметром. Тип значения, переданного напрямую, при записи командой не проверяется.

Попытка завершается ошибкой, и действует `retry`, когда программа выходит с ненулевым статусом; когда результат объявлен, а манифеста нет; или когда манифест не разбирается или называет не в точности объявленный результат. Программа не должна выходить, пока все запущенное ею не закончило писать. Она входит в ту же группу процессов, что и процесс, который ее запускает, поэтому `kill 0` приводит к ошибке попытки.

Отклоняется при импорте модуля потока: имя входа, недопустимое в Python (`TypeError`). Отклоняется при компиляции: пустые `command` или `image`. Вызов задачи вне потока вызывает `TypeError`.

```python
from ostro import container, flow

square = container(command=["square-program"], inputs={"n": int}, output=int, name="square")


@flow(namespace="examples")
def squares(n: int = 3) -> None:
    square(square(n))
```

Подробнее: [«Что выполняет воркер»](/ru/learn/what-a-worker-runs) и [«Задачи-команды»](/ru/guides/command-tasks).

## after

```python
def after(downstream: object, *upstream: object) -> None
```

Заставляет `downstream` ждать задачи из `upstream`, не передавая данных. Аргументы — это то, что вернули вызовы задач в этом теле потока. Для [`rule`](#task) они такие же задачи перед ней, как и все остальные. Вне тела потока `after()` ничего не делает.

Отклоняется при компиляции: сама задача вместо того, что вернул ее вызов, все, что не дескриптор, дескриптор из другого потока, параметр потока и порядок, образующий цикл.

```python
from ostro import after, flow, task


@task
def load() -> None:
    print("loaded")


@task
def notify() -> None:
    print("done")


@flow(namespace="examples")
def load_then_notify() -> None:
    loaded = load()
    notified = notify()
    after(notified, loaded)
```

Подробнее: [«Потоки и задачи»](/ru/learn/flows-and-tasks).

## Retry

```python
@dataclass(frozen=True)
class Retry:
    max_attempts: int = 1
    delay: timedelta = timedelta(minutes=1)
    backoff: float = 1.0
    max_delay: timedelta = timedelta(hours=1)
```

Сколько раз задача может завершиться ошибкой в собственном коде и сколько ждать между попытками.

| Поле | По умолчанию | Допустимо | Что означает |
| --- | --- | --- | --- |
| `max_attempts` | `1` | от 1 до 4294967295 | Число попыток, которые могут завершиться ошибкой в коде пользователя, включая первую. `1` означает, что повторов нет. |
| `delay` | 1 минута | от 0 до десяти лет | Пауза перед второй попыткой. |
| `backoff` | `1.0` | конечное число, 1 или больше | Каждая пауза равна предыдущей, умноженной на это число. |
| `max_delay` | 1 час | от 0 до десяти лет | Ни одна пауза не длиннее этой, включая первую. |

Поля проверяются, когда компилируется поток, который их использует, а не при создании `Retry`.

Попытка, код которой вызывает исключение, повторяется, пока остаются попытки. Значение, не подходящее под объявленный тип, приводит к ошибке задачи без повтора, потому что следующая попытка получила бы то же самое.

Попытки, потерянные вместе с воркером, считаются отдельно и этот запас не расходуют. Сбой, который агент относит на счет платформы, например собственный перезапуск, пока задача работала, считается отдельно, только когда включена возможность [`failure-cause`](/ru/reference/cli#enable-feature). До этого он расходует собственные попытки задачи, поэтому при одной попытке по умолчанию задача завершается ошибкой. См. [«Запуски и попытки»](/ru/learn/runs-and-attempts).

Здесь паузы составляют 30, 60 и 120 секунд.

```python
from datetime import timedelta

from ostro import Retry, flow, task

patient = Retry(
    max_attempts=4, delay=timedelta(seconds=30), backoff=2.0, max_delay=timedelta(minutes=10)
)


@task(retry=patient)
def call_service() -> None:
    print("calling")


@flow(namespace="examples")
def nightly_call() -> None:
    call_service()
```

## Limit

```python
@dataclass(frozen=True)
class Limit:
    name: str
    capacity: int

    def use(self, weight: int) -> LimitUse
```

Именованная емкость, общая для всех задач, которые ее используют, из всех потоков. `limits=[database]` берет вес 1; `limits=[database.use(2)]` берет 2.

| Параметр | Допустимо | Что означает |
| --- | --- | --- |
| `name` | строка; кластер принимает от 1 до 250 байт, без нулевого символа | Как лимит называется в кластере. |
| `capacity` | от 1 до 4294967295 | Какой суммарный вес может быть занят одновременно. |
| `weight` | от 1 до `capacity` | Сколько из него занимает одна задача. |

Емкость не входит в скомпилированный поток. Компиляция записывает ее в `limits.json`, а кластер получает ее из [`ostro-server set-limit`](/ru/reference/cli#set-limit). Задача, использующая лимит, который кластеру не задали, ждет. `python -m ostro run` и [набор для тестов](/ru/reference/testing) задают лимиты сами.

Отклоняется при компиляции: лимит, названный дважды в одной задаче, вес больше емкости и одно имя с двумя разными емкостями.

```python
from ostro import Limit, flow, task

database = Limit("database", 4)


@task(limits=[database])
def read() -> None:
    print("read")


@task(limits=[database.use(2)])
def rebuild() -> None:
    print("rebuild")


@flow(namespace="examples")
def maintenance() -> None:
    read()
    rebuild()
```

Подробнее: [«Лимиты и пулы»](/ru/learn/limits).

## Ref

```python
type Ref[T] = T
```

Аннотация, которая говорит, что значение лежит в объектном хранилище, а передается только ссылка на него. Для средства проверки типов `Ref[T]` — это `T`. Она допускается только самым внешним типом параметра или возвращаемого значения задачи, принимает ровно один тип и не допускается у параметра потока.

Результат `Ref` можно передать только в параметр `Ref`, а результат, передаваемый напрямую, — только в такой же параметр. Результат без `Ref` может занимать в JSON не больше 4096 байт; если он длиннее, попытка завершается ошибкой. Задаче, у которой вход или результат `Ref`, нужен воркер с объектным хранилищем или с [`OSTRO_LOCAL_STORAGE`](/ru/reference/settings#ostro-local-storage), как при локальном запуске.

```python
from ostro import Ref, flow, task


@task
def numbers(n: int) -> Ref[list[int]]:
    return list(range(n))


@task
def total(values: Ref[list[int]]) -> int:
    return sum(values)


@flow(namespace="examples")
def sums(n: int = 1000) -> None:
    total(numbers(n))
```

Подробнее: [«Как данные переходят между задачами»](/ru/learn/data).

## Schema

```python
@typing.dataclass_transform()
class Schema
```

Базовый класс записей и строк таблиц. Поля — это атрибуты класса с аннотациями. Подкласс становится датаклассом, поэтому запись можно написать как константу. `@dataclass(frozen=True)` над классом делает его неизменяемым. Обычный датакласс годится везде, где годится подкласс `Schema`.

Тип поля — один из [типов выше](#types-of-parameters-and-outputs). Запись, содержащая саму себя, отклоняется.

```python
from datetime import date
from decimal import Decimal

from ostro import Schema, flow, task


class Order(Schema):
    order_id: int
    day: date
    amount: Decimal


@task
def first_order(day: date) -> Order:
    return Order(order_id=1, day=day, amount=Decimal("9.50"))


@task
def show(order: Order) -> None:
    print(order.order_id, order.amount)


@flow(namespace="examples")
def one_order(day: date) -> None:
    show(first_order(day))
```

Подробнее: [«Как данные переходят между задачами»](/ru/learn/data).

## Table

```python
class Table[T](typing.Protocol):
    def __iter__(self) -> Iterator[T]: ...
```

Строки со столбцами `T`, подкласса `Schema` или датакласса. Задача возвращает любой итерируемый набор строк. Задача, которая принимает таблицу, получает итератор: строки читаются из хранилища по мере того, как их берут, поэтому прочитать его можно один раз.

Пишите ее как `Ref[Table[Row]]`. Компилятор принимает и `Table[Row]` без `Ref`, но таблица передается только по ссылке, и такая задача завершается ошибкой при выполнении. Таблица не может быть константой.

```python
from ostro import Ref, Schema, Table, flow, task


class Row(Schema):
    n: int


@task
def make_rows(count: int) -> Ref[Table[Row]]:
    return (Row(n=i) for i in range(count))


@task
def sum_rows(rows: Ref[Table[Row]]) -> int:
    return sum(row.n for row in rows)


@flow(namespace="examples")
def row_sum(count: int = 10000) -> None:
    sum_rows(make_rows(count))
```

Подробнее: [«Как данные переходят между задачами»](/ru/learn/data).

## cron

```python
def cron(expression: str, *, tz: str = "UTC") -> Cron
```

Расписание cron из пяти полей в часовом поясе `tz`: минута, час, день месяца, месяц, день недели.

| Поле | Значения |
| --- | --- |
| минута | от 0 до 59 |
| час | от 0 до 23 |
| день месяца | от 1 до 31 или `L` — последний день месяца |
| месяц | от 1 до 12 или от `jan` до `dec` |
| день недели | от 0 до 7, где 0 и 7 — воскресенье, или от `sun` до `sat`; `5#3` — третья пятница |

Поле — это `*`, значение, диапазон (`1-5` или `22-2`, который переходит через край), шаг (`*/15`, `10-30/5`, `5/10`, с шагом от 1 до 127) или список из всего этого. Когда ни день месяца, ни день недели не равны `*`, расписание срабатывает в день, который подходит хотя бы под одно из них. Слова вроде `@daily` отклоняются.

Когда в часовом поясе переводят часы, а в поле часа стоит `*` или `*/1`, время, которое наступает дважды, срабатывает дважды, а пропущенное не срабатывает. При любом другом поле часа повторяющееся время срабатывает один раз, при втором наступлении, а пропущенное — со сдвигом вперед.

Выражение и часовой пояс проверяются при компиляции.

```python
from ostro import cron, flow, task


@task
def report() -> None:
    print("report")


@flow(namespace="examples", schedule=cron("30 6 * * mon-fri", tz="Europe/Berlin"))
def weekday_report() -> None:
    report()
```

Подробнее: [«Расписания»](/ru/learn/schedules).

## daily

```python
def daily(*, at: str = "00:00", tz: str = "UTC") -> Cron
```

Каждый день в `at` в часовом поясе `tz`. Возвращает расписание cron `M H * * *`.

`at` — время суток с точностью до минуты, например `"03:00"`. `daily()` сразу вызывает `ValueError` для времени, которое не может прочитать, для времени с секундами и для времени, в котором указан часовой пояс. Сам пояс проверяется при компиляции.

```python
from ostro import daily, flow, task


@task
def clean() -> None:
    print("clean")


@flow(namespace="examples", schedule=daily(at="03:00", tz="Europe/Berlin"))
def nightly_clean() -> None:
    clean()
```

Подробнее: [«Расписания»](/ru/learn/schedules).

## every

```python
def every(interval: timedelta, *, anchor: datetime = EPOCH) -> Every
```

Запуск через каждый `interval`. Время по расписанию — это `anchor` плюс целое число интервалов, как до него, так и после: эта опорная точка задает фазу, а не дату начала. `EPOCH` — это 1970-01-01 00:00 UTC, поэтому при интервале, на который нацело делятся час или сутки, запуски приходятся на начало каждого часа или на полночь UTC.

| Параметр | Допустимо |
| --- | --- |
| `interval` | от 1 секунды до десяти лет |
| `anchor` | `datetime` с часовым поясом, в годах с 1 по 9998 |

Оба проверяются при компиляции.

```python
from datetime import timedelta

from ostro import every, flow, task


@task
def poll() -> None:
    print("poll")


@flow(namespace="examples", schedule=every(timedelta(minutes=5)))
def poller() -> None:
    poll()
```

Подробнее: [«Расписания»](/ru/learn/schedules).

## context

```python
def context() -> Context
```

[Context](#context-class) выполняющейся задачи. Вне выполняющейся задачи вызывает `LookupError`. Тест, который вызывает задачу как обычную функцию, подменяет `ostro.context`, как показано ниже.

```python
from unittest import mock

import ostro


@ostro.task
def key() -> str:
    return ostro.context().idempotency_key


fake = ostro.Context(attempt=2, idempotency_key="k", partition=None, params={})
with mock.patch("ostro.context", return_value=fake):
    assert key() == "k"
```

Подробнее: [«Запуски и попытки»](/ru/learn/runs-and-attempts).

## Context {#context-class}

```python
@dataclass(frozen=True)
class Context:
    attempt: int
    idempotency_key: str
    partition: str | None
    params: Mapping[str, object]
```

Попытка, в которой выполняется задача.

| Поле | Что означает |
| --- | --- |
| `attempt` | Считается с 1 и растет с каждой следующей попыткой. |
| `idempotency_key` | Один и тот же для всех попыток одной задачи в одном запуске: `{flow}/{run key}/{generation}/{task id}`. С его помощью запись во внешнюю систему можно безопасно повторить. |
| `partition` | Партиция запуска. У запуска по расписанию это его время по расписанию. У запуска, который вы запросили в кластере, это `None`. |
| `params` | Параметры запуска в виде значений JSON, не преобразованные в ваши типы. |

[Задача-команда](#container) получает первые три как переменные окружения.

```python
import ostro
from ostro import flow, task


@task
def which_attempt() -> None:
    running = ostro.context()
    print(running.attempt, running.idempotency_key, running.partition, running.params)


@flow(namespace="examples")
def report_attempt() -> None:
    which_attempt()
```

Подробнее: [«Запуски и попытки»](/ru/learn/runs-and-attempts).

## secret

```python
def secret(name: str) -> str
```

Текст секрета, который выполняющаяся задача объявила в `secrets`. Воркер читает его для этой попытки. Вне выполняющейся задачи и для имени, которое задача не объявила, вызывает `LookupError`.

```python
from ostro import flow, secret, task


@task(secrets=["api_token"])
def check_token() -> None:
    token = secret("api_token")
    print(f"the token has {len(token)} characters")


@flow(namespace="examples")
def check() -> None:
    check_token()
```

Подробнее: [«Секреты и подключения»](/ru/guides/secrets-and-connections).

## connection

```python
def connection(name: str) -> Connection
```

Секрет с этим именем, прочитанный как [Connection](#connection-class): URI или объект JSON, как их читает Airflow из переменной `AIRFLOW_CONN_...`. Ошибки те же, что у [`secret`](#secret), и `ValueError` для секрета, который не является ни тем, ни другим. Значение в тексте ошибки не цитируется.

```python
from ostro import connection, flow, task


@task(secrets=["warehouse"])
def where() -> None:
    warehouse = connection("warehouse")
    print(warehouse.type, warehouse.host, warehouse.port)


@flow(namespace="examples")
def show_where() -> None:
    where()
```

Подробнее: [«Перенести подключения из Airflow»](/ru/guides/secrets-and-connections#перенести-подключения-из-airflow).

## Connection {#connection-class}

```python
@dataclass(frozen=True)
class Connection:
    type: str | None
    host: str | None
    port: int | None
    login: str | None
    password: str | None
    schema: str | None
    extra: dict[str, Any]
```

Как достучаться до внешней системы. То, о чем секрет не говорит, равно `None` или пусто. В тексте объекта, каким его покажет `print` или лог, нет ни `password`, ни `extra`.

## compile_flow {#compile_flow}

```python
def compile_flow(target: Flow[..., object], *, image: str, pool: str) -> Compiled
```

Компилирует один поток в тот вид, который выполняет ядро. Одни и те же входные данные дают одни и те же байты. Чаще всего вместо этого используют [`python -m ostro compile`](/ru/reference/cli#compile).

| Параметр | Что означает |
| --- | --- |
| `target` | Функция с декоратором `flow`. |
| `image` | Дайджест образа с кодом, который записывается в поток. |
| `pool` | Пул, агенты которого выполняют задачи потока. |

Вызывает [`CompileError`](#compileerror) со всеми найденными проблемами. Версия скомпилированного потока — это SHA-256 его канонического JSON с пустым `version`.

Когда каталог `examples` из репозитория находится в `PYTHONPATH`:

```python
from demo import chain
from ostro import compile_flow

compiled = compile_flow(chain, image="local", pool="default")
print(compiled.ir["id"], [task["id"] for task in compiled.ir["tasks"]])
```

```text
chain ['double', 'flaky', 'slow', 'total']
```

Подробнее: [«Опубликовать и запустить поток»](/ru/guides/publish-and-run).

## Compiled

```python
@dataclass(frozen=True)
class Compiled:
    ir: dict[str, object]
    limits: dict[str, int]
    sources: dict[str, str]
```

То, что возвращает `compile_flow`.

| Поле | Что содержит |
| --- | --- |
| `ir` | Поток в виде значений JSON: то, что публикуется в кластер. |
| `limits` | Емкость каждого лимита, который использует поток, по именам. В `ir` для них нет места. |
| `sources` | Исходный текст каждой задачи на Python, по ее идентификатору. Хеш этого текста есть в `ir`. |

```python
from demo import mixed
from ostro import compile_flow

compiled = compile_flow(mixed, image="local", pool="default")
print(sorted(compiled.sources))
```

```text
['double', 'summary']
```

У задач-команд `square` и `add_one` нет исходного кода на Python. Подробнее: [«Опубликовать и запустить поток»](/ru/guides/publish-and-run).

## CompileError

```python
class CompileError(Exception):
    def __init__(self, problems: list[str]) -> None
```

Поток нельзя скомпилировать. `problems` — это список всего, что найдено; текст исключения — тот же список, по одной проблеме в строке. Проблема называет, насколько это возможно, то, к чему она относится: поток, задачу, файл и строку, параметр.

```python
from ostro import CompileError, compile_flow, flow


@flow(namespace="two words", max_active_runs=0)
def broken() -> None:
    pass


try:
    compile_flow(broken, image="local", pool="default")
except CompileError as error:
    for problem in error.problems:
        print(problem)
```

```text
flow `broken`: the namespace must be 1 to 250 letters, digits, `_`, `.` or `-`, not 'two words'
flow `broken`: max_active_runs must be a whole number from 1 to 4294967295, not 0
```

Подробнее: [«Потоки и задачи»](/ru/learn/flows-and-tasks).
