# Step 5: compiler

Measured on the earlier design; kept for the record. It is not a statement about the current code.

Run on 2026-12-17 over the example DAGs shipped with Airflow 3.4.1, because the real DAG repository is not available.
Apple M4 Pro, 14 cores, macOS 27.2.

| | Core examples | Standard provider examples |
| --- | ---: | ---: |
| Compile, and the core accepts the graph | 36 | 23 |
| Refused with a reason | 59 | 2 |
| Failed without a clear reason | 0 | 0 |

Why DAGs were refused (the first reason of each):

| Reason | DAGs |
| --- | ---: |
| schedule depends on assets or partitions | 37 |
| produces asset events (`--allow asset-events`) | 13 |
| task loops | 4 |
| `dagrun_timeout` | 2 |
| `depends_on_past`, deadline alert, mapped task group, priority strategy of a plugin, human-in-the-loop | 1 each |

```sh
cd python
python -m compiler .venv/lib/python3.12/site-packages/airflow/example_dags --out graphs
../target/debug/ostro-server check-dag graphs/*.json
```

`tests/test_compiler.py` covers: the content of a graph; scopes of setups and teardowns; the same version for the same
source and inputs, at another path and with another environment; a new version when imported code changes; no
network, no secrets; undeclared inputs, random values, the current time, crashes and endless loops as errors. It was run on
macOS and on Linux in three ways: in a container without network, with a network and the right to create a namespace as
root, and the same as an ordinary user. With a network and without that right the compiler refused to start, as it should.

An earlier version ran both imports at the same time. It did not notice `start_date=datetime.now()`: the two read
the clock within 34 µs of each other and gave the same millisecond. They now run one after the other.

Not shown: that 50 production DAGs compile. That needs the repository.
