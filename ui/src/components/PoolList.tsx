import { Fragment } from "react";
import { formatTime, ms } from "../api/clock";
import type { AgentRow, Head, PoolRow } from "../gen/console_pb";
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

function why({ known, connected, held, sinceMs, presumedGoneMs }: AgentRow): string {
  if (!known) return "The leader does not know this agent; only what it holds is known.";
  if (connected) return "";
  const since = sinceMs === undefined ? "Since when is not recorded. " : `Since ${formatTime(ms(sinceMs))}. `;
  if (held === 0) return since;
  const first = presumedGoneMs === undefined ? "" : `, the first at ${formatTime(ms(presumedGoneMs))}`;
  return `${since}Its tasks keep their slots until they are presumed gone${first}, or until it is confirmed gone.`;
}

function Agent({ agent, agentsKnown }: { agent: AgentRow; agentsKnown: boolean }) {
  const { name, known, connected, held, capacity } = agent;
  const text = agentsKnown && why(agent);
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
            </>
          )}
        </span>
      </div>
      {text && <p className="why">{text}</p>}
    </li>
  );
}

export function PoolList({ pools, head: { agentsKnown, leader } }: { pools: PoolRow[]; head: Head }) {
  return (
    <>
      {pools.length === 0 ? (
        <p className="sheet empty">There are no pools.</p>
      ) : (
        <ul className="sheet list">
          {pools.map((pool) => (
            <Fragment key={pool.name}>
              <li>
                <div className="line">
                  <span className="name">{pool.name}</span>
                  <span className="figure">
                    <Ready pool={pool} agentsKnown={agentsKnown} />
                  </span>
                </div>
              </li>
              {pool.agents.map((agent) => (
                <Agent key={agent.name} agent={agent} agentsKnown={agentsKnown} />
              ))}
            </Fragment>
          ))}
        </ul>
      )}
      <p className="note">
        {agentsKnown
          ? `Agents as the leader${leader && `, ${leader},`} knows them.`
          : "Only the leader knows the agents, and it could not be asked."}
      </p>
    </>
  );
}
