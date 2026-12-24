// The graph in words: the same tasks and what they wait for, for who cannot use the picture.
import { Link } from "@tanstack/react-router";
import { taskState } from "../api/flow";
import type { Edge } from "../gen/console_pb";
import type { GraphTask } from "./FlowGraph";
import { StateMark } from "./StateMark";
import { Body, Cell, ColumnHead, Head, Row, Table } from "./ui/table";

const None = ({ children = "none" }: { children?: string }) => <span className="muted">{children}</span>;

export function TaskTable({ tasks, edges, run }: { tasks: GraphTask[]; edges: Edge[]; run?: string }) {
  // The same two tasks may be joined more than once: by each value that passes, and by order.
  const before = new Map<string, Map<string, boolean>>();
  for (const { from, to, orderOnly } of edges) {
    const upstream = before.get(to) ?? new Map<string, boolean>();
    upstream.set(from, orderOnly && (upstream.get(from) ?? true));
    before.set(to, upstream);
  }
  return (
    <div className="sheet">
      <Table className="board tasks">
        <Head>
          <Row>
            <ColumnHead>Task</ColumnHead>
            {run && <ColumnHead>State</ColumnHead>}
            {run && <ColumnHead>Attempt</ColumnHead>}
            <ColumnHead>Kind</ColumnHead>
            <ColumnHead>Upstream</ColumnHead>
          </Row>
        </Head>
        <Body>
          {tasks.map((task) => (
            <Row key={task.id}>
              <Cell className="task-name">
                {run ? (
                  <Link to="/runs/$run" params={{ run }} hash={`task-${task.id}`}>
                    {task.id}
                  </Link>
                ) : (
                  task.id
                )}
              </Cell>
              {run && (
                <Cell>
                  {task.state === undefined ? null : (
                    <StateMark {...taskState({ state: task.state, remark: task.remark })} />
                  )}
                </Cell>
              )}
              {run && <Cell data-label="Attempt">{task.attempt || <None />}</Cell>}
              <Cell data-label="Kind">{task.kind || <None>not known</None>}</Cell>
              <Cell className="upstream" data-label="Upstream">
                {[...(before.get(task.id) ?? [])]
                  .map(([id, orderOnly]) => (orderOnly ? `${id} (order only)` : id))
                  .join(", ") || <None />}
              </Cell>
            </Row>
          ))}
        </Body>
      </Table>
    </div>
  );
}
