//! An example command task: it reads the number `n` it is given and answers with its square. It does what a program in
//! any language does as a task: its inputs are files under `OSTRO_IN`, and `manifest.json` under `OSTRO_OUT` names its
//! outputs.

use std::path::PathBuf;

use anyhow::Context as _;

/// The directory the runner names in `variable`.
fn directory(variable: &str) -> anyhow::Result<PathBuf> {
    let named = std::env::var_os(variable).with_context(|| format!("{variable} is not set: run this as a task"))?;
    Ok(PathBuf::from(named))
}

fn main() -> anyhow::Result<()> {
    let given = directory("OSTRO_IN")?.join("n.json");
    let text = std::fs::read(&given).with_context(|| format!("cannot read {}", given.display()))?;
    let n: i64 = serde_json::from_slice(&text).context("`n` is not a whole number")?;
    let square = n.checked_mul(n).context("the square does not fit in 64 bits")?;
    println!("ostro-example-task: {n} squared is {square}");
    let manifest = serde_json::json!({"outputs": {"return": {"value": square}}});
    std::fs::write(directory("OSTRO_OUT")?.join("manifest.json"), manifest.to_string())?;
    Ok(())
}
