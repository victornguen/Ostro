import { Fragment } from "react";
import { formatTime, ms, nodeName } from "../api/clock";
import type { AgentRow, Head, PoolRow } from "../gen/console_pb";
import { Measure } from "./Measure";
import { StateMark } from "./StateMark";

function Ready({ pool: { ready, agents }, agentsKnown }: { pool: PoolRow; agentsKnown: boolean }) {
  if (ready === 0) return "nothing waits";
  const connected = agents.filter((agent) => agent.connected);
  let room = "";
  // Of an agent the leader does not know, only what it holds is recorded.
  if (agentsKnown && agents.every(({ known }) => known)) {
    if (connected.length === 0) room = ", no agent is connected";
    else if (connected.every(({ held, capacity }) => held >= capacity)) room = ", no agent has room";
  }
  return (
    <>
      <b>{ready}</b> {ready === 1 ? "task" : "tasks"} ready{room}
    </>
  );
}

function why({ known, connected, held, sinceMs, presumedGoneMs }: AgentRow, detailed: boolean): string {
  if (!known) return "The leader does not know this agent; only what it holds is known.";
  const since = sinceMs === undefined ? "Since when is not recorded. " : `Since ${formatTime(ms(sinceMs))}. `;
  if (connected) return detailed ? since : "";
  if (held === 0) return since;
  const first = presumedGoneMs === undefined ? "" : `, the first at ${formatTime(ms(presumedGoneMs))}`;
  return `${since}Its tasks keep their slots until they are presumed gone${first}, or until it is confirmed gone.`;
}

type AgentProps = { agent: AgentRow; agentsKnown: boolean; detailed: boolean };

function Agent({ agent, agentsKnown, detailed }: AgentProps) {
  const { name, known, connected, held, capacity } = agent;
  const text = agentsKnown && why(agent, detailed);
  return (
    <li className="child">
      <div className="line">
        <span className="name">{name}</span>
        {agentsKnown &&
          (connected ? (
            <StateMark mark="done" word="Connected" />
          ) : (
            <StateMark mark="run" tone="wait" word={known ? "Not connected" : "Not known"} />
          ))}
        <span className="figure">
          {agentsKnown && connected ? (
            <>
              <b>{held}</b> of {capacity} in use
            </>
          ) : (
            <>
              holds <b>{held}</b>
              {detailed && agentsKnown && known && ` of ${capacity}`}
            </>
          )}
        </span>
      </div>
      {/* Drawn where the capacity is written too. */}
      {detailed && agentsKnown && known && <Measure held={held} capacity={capacity} />}
      {text && <p className="why">{text}</p>}
    </li>
  );
}

// What the page of the pools says of one beyond the overview's list.
function PoolText({ pool, agentsKnown }: { pool: PoolRow; agentsKnown: boolean }) {
  const { ready, readySinceMs, agents } = pool;
  const waits =
    readySinceMs === undefined
      ? "Since when is not recorded."
      : `${ready === 1 ? "It" : "The longest"} has been ready since ${formatTime(ms(readySinceMs))}.`;
  const none = agentsKnown && agents.length === 0 && "The leader knows no agent of this pool.";
  const text = [ready > 0 && waits, none].filter(Boolean).join(" ");
  return text && <p className="why">{text}</p>;
}

type PoolListProps = { pools: PoolRow[]; head: Head; detailed?: boolean };

// `detailed`: with since when tasks wait and agents are connected, and a sheet to each pool.
export function PoolList({ pools, head: { agentsKnown, leader }, detailed = false }: PoolListProps) {
  const items = pools.map((pool) => (
    <Fragment key={pool.name}>
      <li>
        <div className="line">
          <span className="name">{pool.name}</span>
          <span className="figure">
            <Ready pool={pool} agentsKnown={agentsKnown} />
          </span>
        </div>
        {detailed && <PoolText pool={pool} agentsKnown={agentsKnown} />}
      </li>
      {pool.agents.map((agent) => (
        <Agent key={agent.name} agent={agent} agentsKnown={agentsKnown} detailed={detailed} />
      ))}
    </Fragment>
  ));
  return (
    <>
      {pools.length === 0 ? (
        <p className="sheet empty">There are no pools.</p>
      ) : detailed ? (
        <div className="cards">
          {items.map((item) => (
            <ul key={item.key} className="sheet list">
              {item}
            </ul>
          ))}
        </div>
      ) : (
        <ul className="sheet list">{items}</ul>
      )}
      <p className="note">
        {agentsKnown
          ? `Agents as the leader${leader && `, ${nodeName(leader)},`} knows them.`
          : "Only the leader knows the agents, and it could not be asked."}
      </p>
    </>
  );
}
