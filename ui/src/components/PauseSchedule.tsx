// "Pause schedule" and "Resume schedule" of a flow's page: the button, and what stands under it. Neither asks first:
// either can be taken back with one press.
import { useMutation } from "@tanstack/react-query";
import { useEffect, useRef } from "react";
import { flowQuery, isOlder, overviewQuery, queryClient, setPaused } from "../api/client";
import { isPaused } from "../api/flow";
import type { FlowRow } from "../gen/console_pb";
import { Failure } from "./Failure";
import { Button } from "./ui/button";

// The node that answers the page may read a change a moment after the leader has made it.
const SETTLE_MS = 1000;

// Asked at once, also while updates are paused: the page must not go on saying what was before.
const refresh = (flow: string) =>
  Promise.all(
    [flowQuery(flow).queryKey, overviewQuery().queryKey].map((queryKey) => queryClient.invalidateQueries({ queryKey })),
  );

const shows = async (flow: string, paused: boolean) => {
  await refresh(flow);
  // On the field that the page draws.
  return queryClient.getQueryData(flowQuery(flow).queryKey)?.flow?.paused === paused;
};

// The press is under way until the page shows what it asked for, or has asked twice and shows what the node says.
export const usePausing = (flow: string) =>
  useMutation({
    mutationFn: async (paused: boolean) => {
      await setPaused(flow, paused);
      if (await shows(flow, paused)) return;
      await new Promise((resolve) => setTimeout(resolve, SETTLE_MS));
      await refresh(flow);
    },
    // Also a refused one: whoever refused may know more than the page does. Its words do not wait for the read.
    onError: () => void refresh(flow),
  });

type Pausing = ReturnType<typeof usePausing>;

// `stale`: the flow's row is an old answer. `needs`: the id of what says that the person may not.
type PauseButtonProps = { flow: FlowRow; pausing: Pausing; stale: boolean; needs?: string };
export function PauseButton({ flow, pausing, stale, needs }: PauseButtonProps) {
  const { mutate, isPending, variables } = pausing;
  if (!flow.schedule?.kind.case) return null;
  // What a press asks for, or the press that is out did.
  const pause = isPending ? variables : !isPaused(flow);
  const off = isPending || stale || needs !== undefined;
  const under = isPending ? (pause ? "Pausing" : "Resuming") : undefined;
  return (
    // Not `disabled`: the focus stays on it while the press is out, and the same button then offers the way back.
    <Button
      aria-disabled={off}
      aria-describedby={needs}
      className="aria-disabled:opacity-60"
      onClick={() => off || mutate(pause)}
    >
      <svg viewBox="0 0 14 14" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.5">
        <path d={pause ? "M5 3v8M9 3v8" : "M4.5 3l6 4-6 4z"} strokeLinecap="round" strokeLinejoin="round" />
      </svg>
      {under ?? (pause ? "Pause schedule" : "Resume schedule")}
    </Button>
  );
}

// An older leader has no such call and no words for it.
const OLDER = "The leader runs an older build, which cannot pause a schedule.";

function Refusal({ error, asked }: { error: Error; asked: boolean }) {
  if (isOlder(error)) {
    return (
      <div className="refusal">
        <p>{OLDER}</p>
      </div>
    );
  }
  return <Failure error={error} safe={`${asked ? "Pausing" : "Resuming"} again is safe.`} />;
}

// `id`: of the refusal, where that is what says that the person may not.
export function PauseNote({ flow, pausing, id }: { flow: FlowRow; pausing: Pausing; id?: string }) {
  const { error, isPending, variables, reset } = pausing;
  // The page shows what the last press asked for.
  const made = !isPending && variables !== undefined && isPaused(flow) === variables;
  const wasMade = useRef(false);
  // The press is then over: a later change is another's, and brings back neither its words nor its refusal.
  useEffect(() => {
    if (wasMade.current && !made && !isPending) reset();
    wasMade.current = made;
  }, [made, isPending, reset]);
  let said = "";
  if (isPending) said = variables ? "Pausing" : "Resuming";
  else if (made) said = variables ? "Schedule paused" : "Schedule resumed";
  return (
    <div className="schedule-note">
      {isPaused(flow) && (
        <p className="paused-words">
          The schedule creates no runs while paused. Publishing the flow again does not resume it. Times missed during
          the pause get no run.
        </p>
      )}
      {/* Both are there before their words, so that these are read out. A refusal of what was made after all goes. */}
      <p role="status" className="sr-only">
        {said}
      </p>
      <div role="alert" id={id}>
        {error && !isPending && !made && <Refusal error={error} asked={variables ?? true} />}
      </div>
    </div>
  );
}
