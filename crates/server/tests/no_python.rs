#![allow(clippy::unwrap_used, clippy::disallowed_types)]

use std::path::{Path, PathBuf};
use std::process::Command;

/// The server has no way to run user code: it embeds no interpreter, starts no processes, and does not depend on the
/// agent.
#[test]
fn inv1_the_server_runs_no_user_code() {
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
        let files = sources(&crates.join(name).join("src"));
        assert!(!files.is_empty(), "{name} has no sources");
        for path in files {
            let source = std::fs::read_to_string(&path).unwrap();
            for call in ["process::Command", "Command::new", "libc::", "exec("] {
                assert!(!source.contains(call), "{} uses {call}", path.display());
            }
        }
    }
}

/// Every file below `dir`, at any depth.
fn sources(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(sources(&path));
        } else {
            found.push(path);
        }
    }
    found
}
