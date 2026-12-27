# 0018. The source of tasks, published with a flow and told by the console's service

Status: accepted, 2026-12-27.

The console is to show the text of each Python task's function as it was published with the version on the page. The
compiler already read that text, to make `code_hash` of it, and kept only the hash.

## Decision

**The text is an object beside the flow, not a part of it.** `python -m ostro compile` writes a file for each Python
task, `DIR/source/{code_hash}.py`: the bytes that were hashed, so the name says what is in it. Tasks that share a
function share the file. A function whose source cannot be read is a compile error, as before, and nothing is written.
The description and every hash in it are what they were. The text does not enter the description, the
journal, what agents and servers say to each other, or a server's memory: every node holds a description for as long as
it holds the flow, and the functions of 4,000 tasks have no place there.

**`put-flow` uploads, then registers.** With the `OSTRO_S3_*` settings it stores each file as `source/{code_hash}` in
the bucket, unless an object is there already, and only then sends the description. So publishing a version twice, or
two flows with one function, leaves one object.

| What it finds | What it does |
| --- | --- |
| no storage settings | says that source is not published, and registers |
| no file for a task, or one over 1 MiB | says which task, and registers |
| a file whose SHA-256 is not its name | stops; the flow is not registered |
| a store that fails or does not answer | stops; the flow is not registered |

**Servers take the agent's settings.** A server reads the same five variables once, at its start. Without them it serves
its pages as before and has no source. With some of them, or with an endpoint or a bucket name it cannot use, it does
not start, as an agent.

**The console asks by hash.** `TaskSpec.code_hash` has the hash of a Python task and is empty for a container task,
whose hash is of its image and command. `GetSource` takes a hash and gives the text. It reads object storage and nothing
of the node, so any server answers. The text under a hash never changes; that there is none can, since a later publish
may store it.

| Answer | When |
| --- | --- |
| INVALID_ARGUMENT | the hash is not 64 lower-case hex digits |
| FAILED_PRECONDITION | this server has no storage settings |
| NOT_FOUND | nothing is stored under the hash |
| UNAVAILABLE | the store did not answer within 3 s or refused the request, or no place to read it came free |
| DATA_LOSS | what is stored is over 1 MiB, is not UTF-8, or its SHA-256 is not the hash |

**Reads of the store have places of their own.** Two at once for the whole server, apart from the two turns in which
the pages ask the node, so no page waits for a store that is slow, and what does wait for it is bounded. A call has the
3 s that a read of history has (0016), for the wait for a place and the read together. Every call of the console that
reads the store is to take these places. What the store said goes to the server's log, not to the browser.

## Limits known

- **Only `put-flow` publishes source.** Neither a version registered by the `PutFlow` call alone nor one published
  before this stores any. Source is found by its hash, so such a version shows what a later publish of the same function
  stores, and until then the console is told NOT_FOUND.
- **`put-flow` and the servers must be given the same store.** Nothing compares them: source in another bucket is
  NOT_FOUND.
- **A damaged object is not repaired by publishing again**, since an object is there. Until it is removed by hand it is
  answered DATA_LOSS.
- **Objects can be left that no flow names**, when a store fails part of the way or the flow is refused after its source
  was stored.
- **A secret written into a function's text is published with it.**
- **While a store does not answer, two calls at a time wait for it** and those behind them are refused when their 3 s
  are up. Pages are not among them.
- **What publishing takes for a large flow was not measured**: `put-flow` asks the store once or twice for each
  function, one after another.

## Not built

- Colouring of the text.
- The source of what a function calls, or of the rest of its module.
- A check that an agent ran the text that was published: an agent runs what its own module holds.
- Expiry: nothing removes stored source, also not when a flow is deactivated.
- Sign-in: whoever reaches the console reads source.
