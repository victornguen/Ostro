#![allow(clippy::unwrap_used, clippy::disallowed_types)]

use std::path::Path;
use std::process::Command;

/// The control plane has no way to run user code: it embeds no interpreter and starts no processes.
#[test]
fn inv1_the_control_plane_cannot_run_python() {
    let tree = Command::new(env!("CARGO"))
        .args(["tree", "-p", "ostro-server", "-e", "normal", "--prefix", "none", "--offline"])
        .output()
        .unwrap();
    let tree = String::from_utf8(tree.stdout).unwrap();
    assert!(tree.contains("ostro-core") && tree.contains("ostro-store"), "{tree}");
    for embedded in ["pyo3", "python3-sys", "cpython", "rustpython", "ostro-agent"] {
        assert!(!tree.contains(embedded), "{embedded} is part of the control plane");
    }
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    for name in ["core", "store", "server"] {
        for file in std::fs::read_dir(crates.join(name).join("src")).unwrap() {
            let path = file.unwrap().path();
            let source = std::fs::read_to_string(&path).unwrap();
            for call in ["process::Command", "Command::new", "libc::", "exec("] {
                assert!(!source.contains(call), "{} uses {call}", path.display());
            }
        }
    }
}
