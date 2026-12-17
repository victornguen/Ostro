@AGENTS.md

## Claude Code workflow

- Every coding task: load `/ponytail:ponytail` first (simplest change that works, root-cause fixes, no speculative code).
  Then load every other skill that fits the task (e.g. `superpowers:systematic-debugging` for bugs,
  `superpowers:brainstorming` / `superpowers:writing-plans` for new features, `supabase-postgres-best-practices`
  for schema and SQL, `rust-best-practices` and `rust-async-patterns` for Rust,
  `superpowers:verification-before-completion` before claiming done).
- Complex tasks (several independent parts, many files, or long research): plan first, then follow
  `superpowers:subagent-driven-development`. Give each subagent one narrow task with full context
  (goal, files, constraints from AGENTS.md, how to verify), run independent ones in parallel, and review their results yourself.
- Pick the subagent's model and effort by the task, cheapest that will do it well:

  | Task | Model | Effort |
  | --- | --- | --- |
  | Search, read, summarize, mechanical edits, running checks | `sonnet` | `low`–`medium` |
  | Ordinary feature or bug fix in one module, writing tests | `sonnet` | `high` |
  | Multi-file change, tricky logic, debugging across crates | `sonnet` | `xhigh`, or `opus` `medium` |
  | State machine, failover, concurrency, migrations, security review | `opus` | `high` |

  Limits: Sonnet 5.5 up to `xhigh`, Opus 5.5 up to `high`. Set both `model` and `effort` explicitly on each subagent.
  Put them in the subagent's title (`description`), e.g. "Fix lease renewal [sonnet/high]".
  Simple tasks (a few file reads or one small edit): do them directly, no subagent.
