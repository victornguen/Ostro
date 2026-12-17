# Ostro

An orchestrator that runs existing Airflow 3 DAGs: a Rust control plane, Postgres as the journal, and the real Airflow
Task SDK in the workers. Early prototype, not usable yet.

`AGENTS.md` has the layout, the rules and the commands. Decisions are in `docs/adr`, measurements in `docs/evidence`.
