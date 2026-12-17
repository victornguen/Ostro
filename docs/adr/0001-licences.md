# 0001. Dependency licences

Status: accepted by the owner, 2026-12-17.

The brief allows Apache-2.0, MIT, BSD, ISC and the PostgreSQL licence. It also requires tokio, sqlx and
the real Airflow Task SDK, and none of those can be installed under that list alone. The owner approved:

| Where | Added | Needed by |
| --- | --- | --- |
| Rust (`deny.toml`) | Unicode-3.0 | `unicode-ident` (every derive macro), `icu_*` (sqlx) |
| Rust | Zlib | `foldhash` (sqlx) |
| Python (`scripts/check_licenses.py`) | MPL-2.0 | `certifi`, `pathspec` |
| Python | Artistic | `text-unidecode`, dual-licensed with GPL; we take it under Artistic |
| Python | PSF-2.0, Unlicense, MIT-0 | `typing_extensions`, `greenlet`, `pathlib_abc`; `email-validator`; `cffi` |

The Python packages exist only in worker and compiler environments, never in a control-plane process.
CI fails on any other licence. AGPL, GPL, SSPL and BSL stay forbidden. Adding a licence needs the owner.
