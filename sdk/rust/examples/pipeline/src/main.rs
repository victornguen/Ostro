//! A project with one flow: take a day's orders, count them and add up their revenue side by side, and report both.
//!
//! The one program it builds compiles the flow and runs its tasks:
//!
//! ```sh
//! cargo run -p pipeline -- ostro compile --out build   # build/orders_rust.json, for `ostro-server put-flow`
//! pipeline ostro task revenue                          # what a worker starts; not for people
//! ```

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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use ostro::{Context, task};
    use serde_json::json;

    use super::{Order, extract, revenue};

    /// A task by itself, with no server: its inputs as JSON would have them, its rows as a list.
    #[test]
    fn revenue_is_added_up_once_the_price_service_is_up() {
        let revenue = task("revenue", revenue);
        let order = json!({"id": 1, "day": "2026-01-01", "city": "Oslo", "amount": 2.5});
        let orders = json!({"orders": [order, order]});
        assert_eq!(revenue.test(&orders).unwrap_err().to_string(), "the price service is not up yet");
        let second = Context { attempt: 2, idempotency_key: "test".into(), partition: None };
        assert_eq!(revenue.test_with(&second, &orders).unwrap(), 5.0);
    }

    #[test]
    fn extract_makes_the_orders_it_is_asked_for() {
        let made = task("extract", extract).test(json!({"day": "2026-03-05", "count": 3})).unwrap();
        let amounts: Vec<f64> = made.into_iter().map(|order: ostro::Result<Order, _>| order.unwrap().amount).collect();
        assert_eq!(amounts, [0.25, 0.5, 0.75]);
    }
}
