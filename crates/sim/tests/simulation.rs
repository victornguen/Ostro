//! A small part of the simulation, for every build. The full one: `cargo run --release -p ostro-sim -- 100000`.

use ostro_sim::{Plan, Stats, World};

/// The simulator panics with the number of the invariant and this test with the seed.
#[test]
fn inv2_to_inv11_hold_under_faults() {
    for seed in 0..300 {
        if std::panic::catch_unwind(|| ostro_sim::run(seed)).is_err() {
            panic!("seed {seed} failed, run it with: cargo run --release -p ostro-sim -- 1 {seed}");
        }
    }
}

/// The simulator checks invariant 10 at the end of every outage run: every attempt of a run nobody cancelled ends
/// with its own result in the journal. This runs more of them than the mixed seeds.
#[test]
fn inv10_running_tasks_survive_an_outage_shorter_than_three_quarters_of_their_lease() {
    let mut started = 0;
    // The seeds the full simulation gives an outage, with and without message faults, up to the bound.
    for seed in (0..100).map(|n| n * 10 + 9) {
        started += World::new(seed, Plan::short_outage(seed)).run().started;
    }
    assert!(started > 1000, "too little ran to show anything: {started}");
}

/// Pools where some agents say that they run packed code and others do not, or say another thing when they come back.
/// The simulator checks at every assignment what the agent said last, at every assignment that arrives and
/// every start that the agent can do the work, and at every pass that work no agent can do holds up nothing.
#[test]
fn inv2_work_that_needs_a_feature_goes_only_to_agents_that_said_it() {
    let mut total = Stats::default();
    for seed in 0..100 {
        total.add(&World::new(seed, Plan { packed: true, agents: 3, ..Plan::chaos(seed) }).run());
    }
    assert!(total.packed > 1000 && total.passed_over > 1000, "too little ran to show anything: {total:?}");
    assert!(total.started > total.packed, "nothing but packed code ran: {total:?}");
    assert!(total.outlived > 10, "too few agents were replaced while work was on its way to them: {total:?}");
}

#[test]
fn the_same_seed_gives_the_same_journal() {
    for seed in 0..20 {
        assert_eq!(ostro_sim::run(seed), ostro_sim::run(seed));
    }
}
