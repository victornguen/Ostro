//! The flows that the Python SDK's tests compile must be flows the core accepts.

#![allow(clippy::unwrap_used, clippy::panic)]
use std::path::Path;

use ostro_core::ir::{Flow, Ir};

#[test]
fn the_core_accepts_what_the_python_sdk_compiles() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/tests/fixtures/ir");
    let mut seen = 0;
    for entry in std::fs::read_dir(&fixtures).unwrap() {
        let path = entry.unwrap().path();
        let ir: Ir = serde_json::from_slice(&std::fs::read(&path).unwrap())
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        Flow::new(ir).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        seen += 1;
    }
    assert!(seen >= 2, "no fixtures in {}", fixtures.display());
}
