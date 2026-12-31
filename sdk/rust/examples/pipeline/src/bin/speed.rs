//! What `tests/speed.rs` measures: a task that does nothing, and one that only computes. `tests/flows/speed_flow.py`
//! is the same in Python.

use std::process::ExitCode;

use ostro::{Flow, Result, task};
use serde::Deserialize;

#[derive(Deserialize)]
struct Work {
    n: i64,
}

fn squares(Work { n }: Work) -> Result<i64> {
    let mut total = 0;
    for i in 1..=n {
        total = (total + i * i) % 1_000_000_007;
    }
    Ok(total)
}

fn main() -> ExitCode {
    let nothing = task("nothing", |(): ()| -> Result<()> { Ok(()) });
    let squares = task("squares", squares);
    let mut empty = Flow::new("speed", "nothing");
    empty.call(&nothing);
    let mut work = Flow::new("speed", "squares");
    let n = work.param_or("n", 20_000_000_i64);
    work.call(squares.with("n", n));
    ostro::main(vec![empty, work])
}
