//! `sqlx::migrate!` alone sees changes of the files that were there at the last build, and not a new one.

fn main() {
    for directory in ["migrations", "changes", "history"] {
        println!("cargo:rerun-if-changed={directory}");
    }
}
