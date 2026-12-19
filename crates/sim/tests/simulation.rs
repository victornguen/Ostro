//! A small part of the simulation, for every build. The full one: `cargo run --release -p ostro-sim -- 100000`.

use ostro_sim::{Plan, World};

/// The simulator panics with the number of the invariant and this test with the seed.
#[test]
fn inv2_to_inv11_hold_under_faults() {
    for seed in 0..300 {
        if std::panic::catch_unwind(|| ostro_sim::run(seed)).is_err() {
            panic!("seed {seed} failed, run it with: cargo run --release -p ostro-sim -- 1 {seed}");
        }
    }
}

/// The simulator checks invariant 10 at the end of every outage run; this runs more of them than the mixed seeds.
#[test]
fn inv10_running_tasks_survive_an_outage_shorter_than_three_quarters_of_their_lease() {
    let mut started = 0;
    for seed in 0..100 {
        started += World::new(seed, Plan::short_outage(seed)).run().started;
    }
    assert!(started > 1000, "too little ran to show anything: {started}");
}

#[test]
fn the_same_seed_gives_the_same_journal() {
    for seed in 0..20 {
        assert_eq!(ostro_sim::run(seed), ostro_sim::run(seed));
    }
}
