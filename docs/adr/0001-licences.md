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

## Amended by the owner, 2026-12-30: AGPL software beside the system

AGPL, GPL, SSPL and BSL stay forbidden for everything that is linked into, vendored in or copied into this
repository: the checks above are unchanged. The owner allows one thing more: a program under the AGPL may be run
**unmodified, as a process of its own that the system talks to over a network protocol**, such as a connection pooler
in front of Postgres. The conditions:

- It is optional. The system starts and passes its tests without it, so nothing a vendor can change or withdraw is
  in the path that must work.
- It is not modified. A changed copy offered over a network would have to be published under the AGPL, and that
  is not our code to carry.
- No code, configuration format or text of it is copied into this repository beyond what configures it.

This is the owner's reading of what the AGPL asks of a user of an unmodified program, not legal advice. SSPL and BSL
programs are not covered: their terms restrict running the program itself.
