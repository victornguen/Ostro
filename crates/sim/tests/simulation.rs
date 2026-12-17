//! A small part of the simulation, for every build. The full one: `cargo run --release -p ostro-sim -- 100000`.

use ostro_sim::{Plan, World};

/// The simulator panics with the number of the invariant and this test with the seed.
#[test]
fn inv2_to_inv9_hold_under_faults() {
    for seed in 0..500 {
        if std::panic::catch_unwind(|| ostro_sim::run(seed)).is_err() {
            panic!("seed {seed} failed, run it with: cargo run --release -p ostro-sim -- 1 {seed}");
        }
    }
}

#[test]
fn inv8_running_tasks_survive_an_outage_of_ten_minutes() {
    let minute = 60_000;
    let mut survived = 0;
    for seed in 0..200 {
        let stats = World::new(seed, Plan { outage: Some((10 * minute, 9 * minute + 30_000)), ..Plan::calm() }).run();
        assert_eq!(stats.self_stops + stats.lost_attempts + stats.rejected_results, 0, "seed {seed}: {stats:?}");
        survived += stats.results;
    }
    assert!(survived > 1000);
}

#[test]
fn the_same_seed_gives_the_same_history() {
    for seed in 0..20 {
        assert_eq!(format!("{:?}", ostro_sim::run(seed)), format!("{:?}", ostro_sim::run(seed)));
    }
}
