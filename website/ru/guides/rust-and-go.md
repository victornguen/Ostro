---
title: Написать поток на Rust или Go
description: Как написать поток и его задачи целиком на Rust или Go, опубликовать его и настроить воркер, который его выполняет.
---

# Написать поток на Rust или Go

Поток и его задачи можно написать на Rust или на Go с помощью SDK для этого языка. Оба SDK устроены одинаково. SDK для Java и Kotlin не реализованы. %product% — ранний прототип, пользоваться им пока нельзя.

## Как это устроено

Проект собирает с помощью SDK одну программу. Эта программа компилирует потоки проекта в описания, которые принимает сервер. Воркер выполняет каждую задачу как [команду](/ru/guides/command-tasks) той же программы, поэтому на серверах и агентах ничего не меняется.

## Подключить SDK

Ни один из двух SDK не опубликован в реестре пакетов. Подключайте его по пути из копии репозитория. Путь модуля Go `ostro.invalid/sdk` — временная заглушка. Для Rust нужна версия 1.100 или новее. Для Go нужна версия 1.25 или новее, а его SDK использует только стандартную библиотеку.

::: code-group

```toml [Rust]
# Cargo.toml
[dependencies]
ostro = { path = "../ostro/sdk/rust" }
serde = { version = "1", features = ["derive"] }
```

```text [Go]
// go.mod
require ostro.invalid/sdk v0.0.0

replace ostro.invalid/sdk => ../ostro/sdk/go
```

:::

## Пример

Один и тот же поток на обоих языках. `extract` создает заказы за день, `count` и `revenue` читают их параллельно, а `report` соединяет два результата. `revenue` нарочно завершается ошибкой в первой попытке и повторяется.

::: code-group

```rust [Rust]
use std::process::ExitCode;
use std::time::Duration;

use ostro::{Date, Flow, Limit, Ref, Result, Retry, Table, context, daily, task};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Order {
    id: i64,
    day: Date,
    city: String,
    amount: f64,
}

#[derive(Deserialize)]
struct Extract {
    day: Date,
    count: i64,
}

/// The orders of a day, made up here where a real task would query them. Rows are written one at a time.
fn extract(Extract { day, count }: Extract) -> Result<Ref<Table<Order>>> {
    let orders = (1..=count).map(move |id| Order {
        id,
        day: day.clone(),
        city: if id % 2 == 0 { "Oslo".into() } else { "Zürich".into() },
        amount: id as f64 * 0.25,
    });
    Ok(Ref(Table::new(orders)))
}

/// What `count` and `revenue` take: the field's name is the input's.
#[derive(Deserialize)]
struct Orders {
    orders: Ref<Table<Order>>,
}

fn count(input: Orders) -> Result<i64> {
    let mut count = 0;
    for order in input.orders {
        order?;
        count += 1;
    }
    Ok(count)
}

fn revenue(input: Orders) -> Result<f64> {
    // Stands for a service that is not up yet. An error fails the attempt, and `retry` gives the task another.
    if context().is_some_and(|running| running.attempt == 1) {
        return Err("the price service is not up yet".into());
    }
    let mut total = 0.0;
    for order in input.orders {
        total += order?.amount;
    }
    Ok(total)
}

#[derive(Deserialize)]
struct Report {
    day: Date,
    orders: i64,
    revenue: f64,
}

fn report(Report { day, orders, revenue }: Report) -> Result<String> {
    Ok(format!("{day}: {orders} orders, {revenue:.2}"))
}

fn flows() -> Vec<Flow> {
    let extract = task("extract", extract).timeout(Duration::from_secs(600));
    let count = task("count", count);
    let retry = Retry { max_attempts: 3, delay: Duration::from_secs(1), ..Retry::default() };
    let revenue = task("revenue", revenue).retry(retry);
    // At most two reports at once, over all runs of all flows.
    let report = task("report", report).limit(Limit { name: "reports", capacity: 2 }, 1);

    let mut flow = Flow::new("examples", "orders_rust").schedule(daily("03:00", "UTC"));
    // A scheduled run is given no parameters, so each has a default.
    let day = flow.param_or("day", Date::from("2026-01-01"));
    let size = flow.param_or("count", 1000_i64);

    let orders = flow.call(extract.with("day", day).with("count", size));
    let number = flow.call(count.with("orders", orders));
    let total = flow.call(revenue.with("orders", orders));
    flow.call(report.with("day", day).with("orders", number).with("revenue", total));
    vec![flow]
}

fn main() -> ExitCode {
    ostro::main(flows())
}
```

```go [Go]
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"ostro.invalid/sdk"
)

// Order is one row of the table that extract returns. The json names are the columns.
type Order struct {
	ID     int        `json:"id"`
	Day    ostro.Date `json:"day"`
	City   string     `json:"city"`
	Amount float64    `json:"amount"`
}

// The inputs of a task are the fields of a struct.
type extractInput struct {
	Day   ostro.Date `json:"day"`
	Count int        `json:"count"`
}

// The orders of a day, made up here where a real task would query them. Rows are written one at a time.
var extract = ostro.NewTask("extract", func(_ context.Context, in extractInput) (ostro.Ref[ostro.Table[Order]], error) {
	return ostro.Ref[ostro.Table[Order]]{V: func(yield func(Order, error) bool) {
		for id := 1; id <= in.Count; id++ {
			city := "Zürich"
			if id%2 == 0 {
				city = "Oslo"
			}
			if !yield(Order{ID: id, Day: in.Day, City: city, Amount: float64(id) * 0.25}, nil) {
				return
			}
		}
	}}, nil
}, ostro.Options{Timeout: 10 * time.Minute})

// What count and revenue take: the field's name is the input's.
type ordersInput struct {
	Orders ostro.Ref[ostro.Table[Order]] `json:"orders"`
}

var count = ostro.NewTask("count", func(_ context.Context, in ordersInput) (int, error) {
	count := 0
	for _, err := range in.Orders.V {
		if err != nil {
			return 0, err
		}
		count++
	}
	return count, nil
})

var revenue = ostro.NewTask("revenue", func(ctx context.Context, in ordersInput) (float64, error) {
	// Stands for a service that is not up yet. An error fails the attempt, and Retry gives the task another.
	if ostro.FromContext(ctx).Attempt == 1 {
		return 0, errors.New("the price service is not up yet")
	}
	total := 0.0
	for order, err := range in.Orders.V {
		if err != nil {
			return 0, err
		}
		total += order.Amount
	}
	return total, nil
}, ostro.Options{Retry: ostro.Retry{MaxAttempts: 3, Delay: time.Second}})

type reportInput struct {
	Day     ostro.Date `json:"day"`
	Orders  int        `json:"orders"`
	Revenue float64    `json:"revenue"`
}

// At most two reports at once, over all runs of all flows.
var reports = ostro.Limit{Name: "reports", Capacity: 2}

var report = ostro.NewTask("report", func(_ context.Context, in reportInput) (string, error) {
	return fmt.Sprintf("%s: %d orders, %.2f", in.Day, in.Orders, in.Revenue), nil
}, ostro.Options{Limits: []ostro.LimitUse{reports.Use(1)}})

var orders = ostro.Flow{
	Namespace: "examples",
	ID:        "orders_go",
	Schedule:  ostro.Daily("03:00", "UTC"),
	// The body runs when the flow is compiled: it wires the tasks, and sees no values.
	Body: func(g *ostro.Graph) {
		// A scheduled run is given no parameters, so each has a default.
		day := ostro.Param(g, "day", ostro.Date("2026-01-01"))
		size := ostro.Param(g, "count", 1000)

		rows := extract.Call(g, ostro.Args{"day": day, "count": size})
		number := count.Call(g, ostro.Args{"orders": rows})
		total := revenue.Call(g, ostro.Args{"orders": rows})
		report.Call(g, ostro.Args{"day": day, "orders": number, "revenue": total})
	},
}

func main() { ostro.Main(orders) }
```

:::

Задача — это функция от одной структуры, поля которой — ее входы. В Go она получает еще и контекст. Возвращает она один результат или ошибку. В Go создавайте задачи на уровне пакета: воркер находит задачу по имени среди тех, что создала программа.

Граф фиксируется при компиляции. Ветвлений и циклов по данным нет.

## Собрать, опубликовать и запустить

Сначала [настройте воркер](#настроить-воркер). Затем выполните эти команды в `sdk/rust` или `sdk/go` копии репозитория; `ostro-server` должен быть в `PATH`, а `OSTRO_SERVERS` — называть ваш кластер:

::: code-group

```sh [Rust]
cargo build --release -p pipeline
target/release/pipeline ostro compile --out compiled
ostro-server check-flow compiled/orders_rust.json
ostro-server set-limit reports 2                    # for each entry of compiled/limits.json
ostro-server put-flow compiled/orders_rust.json
ostro-server trigger orders_rust first-run '{"count": 10}'
```

```sh [Go]
go build -o pipeline ./example
./pipeline ostro compile --out compiled
ostro-server check-flow compiled/orders_go.json
ostro-server set-limit reports 2                    # for each entry of compiled/limits.json
ostro-server put-flow compiled/orders_go.json
ostro-server trigger orders_go first-run '{"count": 10}'
```

:::

У каждой программы, использующей SDK, есть две команды:

- `PROGRAM ostro compile --out DIR [--program NAME_OR_PATH] [--pool POOL]` записывает `DIR/<flow id>.json` для каждого потока и `DIR/limits.json`. Граф с циклом, отсутствующий вход или вход не того типа не принимаются, и тогда ничего не записывается. `--program` — то, как воркер запускает программу: по умолчанию имя ее файла, можно абсолютный путь, без пробелов. `--pool` — по умолчанию `default`.
- `PROGRAM ostro task NAME` запускает воркер. Вручную эту команду не выполняют.

## Типы

| Python | Rust | Go | Примечание |
| --- | --- | --- | --- |
| `bool`, `str` | `bool`, `String` | `bool`, `string` | |
| `int` | от `i8` до `i64`, от `u8` до `u64`, `isize`, `usize` | `int`, от `int8` до `int64`, от `uint8` до `uint32` | В пределах 64 бит со знаком. В Rust слишком большое `u64` приводит к ошибке попытки, а `i128` и `u128` не принимаются. В Go не принимаются `uint` и `uint64`. |
| `float` | `f32`, `f64` | `float32`, `float64` | `NaN` и бесконечность приводят к ошибке попытки. Результат `int` можно подать на вход `float`. |
| `date`, `datetime`, `Decimal` | `Date`, `DateTime`, `Decimal` | `ostro.Date`, `ostro.DateTime`, `ostro.Decimal` | Текст в том виде, в каком его пишет Python: `2026-12-31`, `2026-12-31T06:00:00+00:00`, но не `Z`, `9.50`. |
| `list[T]` | `Vec<T>` | `[]T` | Go записывает nil-значение `[]T` как пустой список. |
| `T \| None` | `Option<T>` | `*T` | |
| `dict` | `HashMap` и `BTreeMap` со строковыми ключами, `serde_json::Value` | `map[string]T`, `map[string]any` | В описании это любой JSON. |
| `Schema` или dataclass | структура | структура | |
| `Enum` | enum, варианты которого не несут данных | нет | Rust берет имена вариантов такими, какими их задает serde. Перечисление Python нельзя подать на вход `string` в Go. |
| `Ref[T]` | `Ref<T>` | `ostro.Ref[T]` | Через хранилище, одним файлом JSON, читается целиком. В Go значение лежит в `.V`. |
| `Ref[Table[Row]]` | `Ref<Table<Row>>` | `ostro.Ref[ostro.Table[Row]]` | Через хранилище, построчным JSON; записывается и читается по одной строке. |

То, что нельзя описать, компиляция не принимает. В Rust это, в частности, кортежи, массивы фиксированной длины, байты, enum с данными и `#[serde(alias)]`; структура с `#[serde(flatten)]` отклоняется или получает тип «любой JSON». В Go это, в частности, встроенные поля, типы, которые сами пишут свой JSON, например `time.Time`, байты, массивы фиксированной длины и ключи словаря, не являющиеся строками.

## Значения по ссылке и таблицы

Значение без `Ref` передается напрямую и занимает не больше 4096 байт JSON. Все, что больше, идет через хранилище: объявляйте это как `Ref`. Таблица строк — это `Ref` от `Table`; она записывается и читается по одной строке, поэтому не обязана целиком помещаться в память.

В примере Rust возвращает `Ref(Table::new(orders))` от итератора и читает строки через `for order in input.orders`. Go возвращает `ostro.Ref[ostro.Table[Order]]{V: ...}` с функцией, которая отдает строки по одной, или с `ostro.Rows(rows)`, и обходит `.V` через range. В обоих языках каждая строка приходит с возможной ошибкой: обрабатывайте ее.

Вход принимается, если в нем есть хотя бы то, что называет его поле: у пишущей стороны полей может быть больше.

## Повторы, тайм-ауты и лимиты

::: code-group

```rust [Rust]
let fetch = task("fetch", fetch)
    .retry(Retry { max_attempts: 3, delay: Duration::from_secs(10), backoff: 2.0, ..Retry::default() })
    .timeout(Duration::from_secs(600))
    .limit(Limit { name: "database", capacity: 4 }, 1);
```

```go [Go]
var database = ostro.Limit{Name: "database", Capacity: 4}

var fetch = ostro.NewTask("fetch", fetchFn, ostro.Options{
	Retry:   ostro.Retry{MaxAttempts: 3, Delay: 10 * time.Second, Backoff: 2},
	Timeout: 10 * time.Minute,
	Limits:  []ostro.LimitUse{database.Use(1)},
})
```

:::

- У задачи одна попытка, если не сказано иначе. Пауза между попытками — минута; она умножается на `backoff`, по умолчанию 1, и перестает расти на часе, если не задана другая наибольшая пауза.
- Тайм-аута нет, пока вы его не зададите. Аренда — пять минут, если не задать другую.
- Лимит — это емкость, общая по имени для задач всех потоков. Оператор задает ее командой `set-limit`.
- Правило запуска — `AllSuccess`, если другое не задано через `rule` в Rust или `Rule` в Go. При `AllDone` или `AnyFailed` (в Go — `ostro.AllDone` и `ostro.AnyFailed`) вход от задачи, не завершившейся успехом, пуст: объявите его как `Option<T>` или `*T`. Вход `Ref` не может быть необязательным, поэтому ему нужно, чтобы его задача завершилась успехом.
- В Go ноль означает «не задано». `Delay: 0` — это пауза в минуту, `ostro.NoDelay` — без паузы, а `MaxAttempts: 0` — одна попытка. В Rust нулевая пауза означает без паузы, а `max_attempts`, равный 0, не принимается.

Задача завершается ошибкой, если возвращает ошибку или паникует, и каждый такой сбой расходует повторы. Выполняющаяся задача может узнать номер попытки, ключ идемпотентности, одинаковый для всех попыток, и партицию запуска: `context()` в Rust, `ostro.FromContext(ctx)` в Go. Контекст Go по тайм-ауту не отменяется: воркер завершает процесс.

## Протестировать одну задачу

Оба SDK прогоняют одну задачу через ее файлы так же, как воркер, без сервера.

::: code-group

```rust [Rust]
let revenue = task("revenue", revenue);
let order = json!({"id": 1, "day": "2026-01-01", "city": "Oslo", "amount": 2.5});
let orders = json!({"orders": [order, order]});
assert_eq!(revenue.test(&orders).unwrap_err().to_string(), "the price service is not up yet");
let second = Context { attempt: 2, idempotency_key: "test".into(), partition: None };
assert_eq!(revenue.test_with(&second, &orders).unwrap(), 5.0);
```

```go [Go]
order := Order{ID: 1, Day: "2026-01-01", City: "Oslo", Amount: 2.5}
in := ordersInput{ostro.Ref[ostro.Table[Order]]{V: ostro.Rows([]Order{order, order})}}
_, err := revenue.Test(context.Background(), in) // "the price service is not up yet"
second := ostro.WithContext(context.Background(), ostro.Context{Attempt: 2, IdempotencyKey: "test"})
total, err := revenue.Test(second, in) // 5
```

:::

## Настроить воркер

Оператор каждого воркера пула настраивает:

- Программу, собранную под систему воркера, там, где ее называет команда: в `PATH`, если указано только имя, или по абсолютному пути, заданному в `--program`. Положите ее в образ воркеров пула.
- `OSTRO_COMMANDS` с этим именем или путем, записанным в точности как в описании, например `OSTRO_COMMANDS="pipeline"`. Воркер не запускает программу, которой нет в списке.
- `OSTRO_POOL`, совпадающий с `--pool` потока.
- Python с пакетом `ostro`, даже для потока без единой задачи на Python: раннер, который запускает команду, написан на Python.
- Для значений по ссылке — объектное хранилище с настройками [`OSTRO_S3_*`](/ru/reference/settings#object-storage) или `OSTRO_LOCAL_STORAGE=yes` на одной машине. Примеру нужно одно из двух.

Для воркера на Linux соберите программу на Linux или кросс-компилируйте ее. Rust: `cargo build --release --target x86_64-unknown-linux-gnu` с компоновщиком для этой платформы. Go: `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build`.

Оба примера собирают программу с именем `pipeline`. Если один пул выполняет оба, дайте одной из них другое имя.

## Несколько языков в одном потоке

Поток, объявленный на Python, может вызывать скомпилированные задачи как [задачи-команды](/ru/guides/command-tasks), и каждая сторона читает то, что записала другая. В потоке, объявленном на Rust или Go, есть только его собственные задачи. Этот поток отдает строки, созданные на Python, задаче `revenue` из примера:

```python
from datetime import date, timedelta

from ostro import Ref, Retry, Schema, Table, container, flow, task


class Order(Schema):
    id: int
    day: date
    city: str
    amount: float


revenue = container(
    command=["pipeline", "ostro", "task", "revenue"],
    inputs={"orders": Ref[Table[Order]]},
    output=float,
    name="revenue",
    retry=Retry(max_attempts=3, delay=timedelta(seconds=1)),
)


@task
def make_orders(day: date) -> Ref[Table[Order]]:
    return [Order(id=1, day=day, city="Oslo", amount=2.5)]


@flow(namespace="examples")
def orders_mixed(day: date = date(2026, 1, 1)) -> None:
    revenue(make_orders(day))
```

Программа может выполнить каждую созданную ею задачу, независимо от того, вызывает ли ее какой-то из ее потоков. В Go `ostro.Main` знает все задачи, созданные через `NewTask`. В Rust `ostro::main` знает задачи, которые вызывают ее потоки; остальные передайте через `ostro::Program::new().flow(flow).task(&score).main()`.

## Скорость

Задача, которая ничего не делает, не становится быстрее: команду по-прежнему запускает раннер на Python. Быстрее выполняется собственная работа задачи. В этих измерениях она заняла в 4,7 раза меньше времени на Rust и в 6,6 раза меньше на Go при суммировании и в 3,8 раза меньше на Go при чтении таблицы.

| Серия | Что измеряли | Задача на Python | Скомпилированная задача |
| --- | --- | --- | --- |
| Rust | запуск с одной задачей, которая ничего не делает | 258 и 263,5 мс | 266,5 и 273 мс |
| Rust | время задачи: сумма квадратов до 20 000 000 | 772,5 и 780 мс | 165,5 и 163,5 мс |
| Go | запуск с одной задачей, которая ничего не делает | 300,5 мс | 308,5 мс |
| Go | время задачи: такая же сумма | 728,5 мс | 111 мс |
| Go | время задачи: сумма одного столбца таблицы в 51 МБ | 6131 мс | 1632 мс |

Читайте эти цифры с учетом оговорок:

- Это медианы 20 запусков, для таблицы — 5. Серию на Rust прогнали дважды, поэтому цифр две.
- Их сняли на одном Apple M4 Pro с 14 ядрами под macOS, с настоящими сервером и агентом. Оба раза машина была занята другими сборками, поэтому на простаивающей машине цифры будут другими.
- Два языка измеряли в отдельных сериях, каждый в сравнении с Python. Сравнивайте значения внутри строки, а не языки между собой.
- В серии на Rust сервер и агент были отладочной сборкой.
- На Linux и на кластере не измеряли.

## Ограничения этих SDK

- Пересобранная программа — не новая версия потока. В описании лежит команда, а не код программы, поэтому публикация после пересборки ничего не меняет, а идущие запуски берут ту программу, которая есть на воркере в момент старта каждой задачи. Чтобы запуск сохранил прежний код, дайте новой сборке другое имя или путь.
- Текст ошибки есть только в логе попытки. В записи о запуске сказано `the command exited with status 1`.
- Задача не может сказать «не повторять».
- Нет одной команды, которая запускает поток на Rust или Go на вашей машине. `python -m ostro run` запускает поток на Python, который вызывает ваши задачи.
- Нет теста, который выполняет весь поток внутри тестового процесса, как это делает [набор для тестов на Python](/ru/reference/testing).
- SDK не опубликованы в реестрах пакетов, а путь модуля Go — заглушка.

Запись о решении, на котором это основано, — `docs/adr/0030-sdks-for-compiled-languages.md`.
