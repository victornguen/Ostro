// The tasks of a flow as its current version declares them: the graph in words too, for who cannot use the picture.
import { ms } from "../api/clock";
import { declaredAs } from "../api/command";
import { exactWords } from "../api/flow";
import { list } from "../api/remark";
import { limitWords, returnWords } from "../api/task";
import type { Edge, TaskSpec } from "../gen/console_pb";
import { TaskLink } from "./TaskLink";
import { Body, Cell, ColumnHead, Head, Row, Table } from "./ui/table";

const None = () => <span className="muted">none</span>;

// What each task waits for, in words.
export function upstreamWords(edges: Edge[]): Map<string, string> {
  // The same two tasks may be joined more than once: by each value that passes, and by order.
  const before = new Map<string, Map<string, boolean>>();
  for (const { from, to, orderOnly } of edges) {
    const upstream = before.get(to) ?? new Map<string, boolean>();
    upstream.set(from, orderOnly && (upstream.get(from) ?? true));
    before.set(to, upstream);
  }
  const words = (upstream: Map<string, boolean>) =>
    list([...upstream].map(([id, orderOnly]) => (orderOnly ? `${id} (order only)` : id)));
  return new Map([...before].map(([to, upstream]) => [to, words(upstream)]));
}

// The lines of a picture in words, for who does not see it.
export function Waits({ tasks, edges, label }: { tasks: { id: string }[]; edges: Edge[]; label: string }) {
  const upstream = upstreamWords(edges);
  return (
    <ul className="sr-only" aria-label={label}>
      {tasks.map(({ id }) => (
        <li key={id}>
          {id}: {upstream.get(id) ? `after ${upstream.get(id)}` : "waits for no task"}
        </li>
      ))}
    </ul>
  );
}

// The rule by which a task starts is said only where it is not the usual one.
const RULES: Record<string, string> = { all_done: "after all ended: ", any_failed: "if any failed: " };

export function TaskTable({ tasks, edges }: { tasks: TaskSpec[]; edges: Edge[] }) {
  const upstream = upstreamWords(edges);
  return (
    <div className="sheet">
      <Table className="board">
        <Head>
          <Row>
            <ColumnHead>Task</ColumnHead>
            <ColumnHead>Kind</ColumnHead>
            <ColumnHead>Waits for</ColumnHead>
            <ColumnHead>Returns</ColumnHead>
            <ColumnHead>Attempts</ColumnHead>
            <ColumnHead>Timeout</ColumnHead>
            <ColumnHead>Limits</ColumnHead>
            <ColumnHead>Entrypoint</ColumnHead>
          </Row>
        </Head>
        <Body>
          {tasks.map((task) => {
            const { id, rule, attempts, timeoutMs, limits, entrypoint } = task;
            const { kind, line } = declaredAs(task);
            const before = upstream.get(id);
            return (
              <Row key={id}>
                <Cell className="task-name">
                  <TaskLink task={id}>{id}</TaskLink>
                </Cell>
                <Cell data-label="Kind">{kind}</Cell>
                <Cell className="upstream" data-label="Waits for">
                  {before ? `${RULES[rule] ?? ""}${before}` : <None />}
                </Cell>
                <Cell className="returns" data-label="Returns">
                  {returnWords(task) || <None />}
                </Cell>
                <Cell data-label="Attempts">{attempts}</Cell>
                <Cell data-label="Timeout">{timeoutMs === undefined ? <None /> : exactWords(ms(timeoutMs))}</Cell>
                <Cell className="limits" data-label="Limits">
                  {limitWords(limits) || <None />}
                </Cell>
                <Cell className="entrypoint" data-label="Entrypoint">
                  {line === undefined ? entrypoint || <None /> : <span className="command-line">{line}</span>}
                </Cell>
              </Row>
            );
          })}
        </Body>
      </Table>
    </div>
  );
}
