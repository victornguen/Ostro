//! `ostro-sim [RUNS] [FIRST_SEED]`: runs that many seeds on all cores and prints the seeds that fail. With one
//! run it prints every event of that seed, to see how a failure came about.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use ostro_sim::Stats;

fn main() {
    let mut arguments = std::env::args().skip(1).map(|a| a.parse::<u64>().expect("RUNS and FIRST_SEED are numbers"));
    let runs = arguments.next().unwrap_or(1000);
    let first = arguments.next().unwrap_or(0);
    if runs == 1 {
        println!("{:#?}", ostro_sim::trace(first));
        return;
    }
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let (next, failed, total) = (AtomicU64::new(0), Mutex::new(Vec::new()), Mutex::new(Stats::default()));
    let began = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let mut stats = Stats::default();
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= runs || failed.lock().expect("no poison").len() >= 10 {
                        break;
                    }
                    match std::panic::catch_unwind(|| ostro_sim::run(first + seed)) {
                        Ok(result) => stats.add(&result),
                        Err(_) => failed.lock().expect("no poison").push(first + seed),
                    }
                }
                total.lock().expect("no poison").add(&stats);
            });
        }
    });
    let elapsed = began.elapsed();
    let total = total.into_inner().expect("no poison");
    println!("{runs} simulations in {elapsed:.1?} on {threads} threads: {total:#?}");
    println!("{:.0} simulated flow runs per second", total.runs as f64 / elapsed.as_secs_f64());
    let failed = failed.into_inner().expect("no poison");
    if !failed.is_empty() {
        println!("FAILED. Reproduce one with: cargo run --release -p ostro-sim -- 1 {}", failed[0]);
        println!("failing seeds: {failed:?}");
        std::process::exit(1);
    }
}
