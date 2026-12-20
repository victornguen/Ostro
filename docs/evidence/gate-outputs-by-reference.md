# Gate: outputs by reference between Python tasks

**Result: passed, as a check and not a measurement.** One task of the SDK writes a table, the next reads it through
storage; the journal holds a reference and none of the rows; the reader gets the version that was accepted although
the object was overwritten meanwhile; and a reader whose code needs a column the writer did not write fails before
its code runs. Run on 2026-12-20 on commit `8b3c01e`, from an archive of that commit, in the Linux container (Debian
12, rustc 1.100.0, Python 3.12.16, release build) with the real agent, its Python runner host, Postgres 17 and a local
S3-compatible store with versioning. [Raw output](raw/gate-outputs-by-reference.txt).

The test is `inv13_a_table_passes_by_reference_and_the_reader_gets_the_accepted_version` in
`crates/server/tests/python.rs`. What it asserts:

- **By reference.** The writer's success in the journal is a reference: the object's address, and the version id, the
  checksum and the size as the store itself answers them, and the schema. No fact holds a byte of the rows.
- **Structural type.** The schema in the reference is the table's columns as the writer's type declares them. A second
  flow, whose reader needs a column `region` that the writer's table lacks, fails with the task's own cause and no
  retry, with the reason naming the input and the missing column, and the reader's code never runs.
- **Pinned version.** While a limit holds the reader back, the test overwrites the object at the same key, which makes
  a new version in the store. The reader then reads the five rows the writer wrote, not the overwrite.
- **No secret.** No log of the agent or the servers, and no fact, holds a signed URL or the storage secret.

The same run of the suite passed `sdk_flow_passes_values_retries_and_outlives_its_leader` and
`sdk_tasks_past_their_timeout_end_on_the_soft_signal_or_the_kill`; `warm_starts` is a measurement that runs only when
asked and was skipped.

## What this does not show

- Any store but the local one, and any size: five rows of JSON lines. No throughput, no large object, no multipart
  write.
- Codecs other than JSON lines, and types other than a table of scalar columns. The SDK's own tests (`Types` in
  `python/tests/test_ostro.py`) cover how the other types are described and compared, without storage.
- A store without versioning, which the agent refuses. A store that answers wrongly about a version is not modelled.
- SDKs in other languages: there is one, in Python.
- What the decision record on outputs by reference lists as provisional
  ([0013](../adr/0013-outputs-by-reference.md)).
