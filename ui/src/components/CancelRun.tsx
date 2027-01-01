// "Cancel run": the question, and what the servers said to it.
import { Code, ConnectError } from "@connectrpc/connect";
import { useMutation } from "@tanstack/react-query";
import { useEffect, useId, useRef, useState } from "react";
import { cancel, isDenied, queryClient, runQuery } from "../api/client";
import { useMay } from "../api/me";
import { isUnfinished } from "../api/run";
import { type RunRow, RunState } from "../gen/console_pb";
import { Failure } from "./Failure";
import { Needs } from "./Needs";
import { useOpener } from "./PageHead";
import { Button } from "./ui/button";

type Props = {
  row: RunRow;
  // The server no longer knows the run.
  gone: boolean;
  // The row is an old answer.
  stale: boolean;
  // The id of what says that the person may not.
  needs?: string;
};

export function CancelRun({ row, gone, stale, needs }: Props) {
  const [open, setOpen] = useState(false);
  const [opener, giveBack] = useOpener();
  const { mutate, reset, isPending, isSuccess, error } = useMutation({
    mutationFn: cancel,
    // Also when the dialog was closed meanwhile: that the run goes on must not pass unseen.
    onError: () => setOpen(true),
    // At once, and also while updates are paused: the page must not go on saying what was before.
    onSettled: (_reply, _error, run) => void queryClient.invalidateQueries({ queryKey: runQuery(run).queryKey }),
  });
  const under = isPending || isSuccess || row.state === RunState.CANCELLING;
  const off = under || stale || needs !== undefined;
  const over = gone ? "This server no longer knows this run." : isUnfinished(row) ? undefined : "This run has ended.";
  function onClose() {
    setOpen(false);
    giveBack();
  }
  function ask() {
    if (off) return;
    reset();
    setOpen(true);
  }
  return (
    <>
      {!over && (
        // Not `disabled`: the focus comes back to it when the dialog closes, and stays while the run is cancelling.
        <Button
          ref={opener}
          variant="danger"
          aria-disabled={off}
          aria-describedby={needs}
          className="aria-disabled:opacity-60"
          onClick={ask}
        >
          <svg viewBox="0 0 14 14" aria-hidden="true">
            <rect
              x="2.75"
              y="2.75"
              width="8.5"
              height="8.5"
              rx="1"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
            />
          </svg>
          {under ? "Cancelling" : "Cancel run"}
        </Button>
      )}
      {open && (
        <Question
          name={`${row.key} of ${row.flow}`}
          over={over}
          pending={isPending}
          done={isSuccess}
          error={error}
          onConfirm={() => mutate(row.run)}
          onClose={onClose}
        />
      )}
    </>
  );
}

function Question(props: {
  name: string;
  // Why there is nothing left to cancel.
  over?: string;
  pending: boolean;
  done: boolean;
  error: Error | null;
  onConfirm: () => void;
  onClose: () => void;
}) {
  const { over, pending, done, error, onConfirm, onClose } = props;
  // As it was asked: of a run whose tasks are gone the servers send no names.
  const [name] = useState(props.name);
  const id = useId();
  const mayRun = useMay("run");
  const off = pending || !mayRun;
  // The servers have just said it.
  const denied = error !== null && isDenied(error);
  const dialog = useRef<HTMLDialogElement>(null);
  const message = useRef<HTMLDivElement>(null);
  const close = useRef<HTMLButtonElement>(null);
  useEffect(() => dialog.current?.showModal(), []);
  // Closed as a person would close it, so that the focus goes back too.
  useEffect(() => {
    if (done) dialog.current?.close();
  }, [done]);
  useEffect(() => {
    if (error) message.current?.focus();
  }, [error]);
  // The button that had the focus may just have gone.
  useEffect(() => {
    if (over && !dialog.current?.contains(document.activeElement)) close.current?.focus();
  }, [over]);
  return (
    <dialog
      ref={dialog}
      className="dialog"
      aria-labelledby={`${id}title`}
      aria-describedby={`${id}what`}
      onClose={onClose}
    >
      <h2 id={`${id}title`}>Cancel run {name}?</h2>
      <p id={`${id}what`} className="fields" aria-live="polite">
        {over
          ? `${over} There is nothing left to cancel.`
          : "Tasks that have not started will not run. Running tasks are told to stop."}
      </p>
      <div role="alert" id={denied ? `${id}needs` : undefined} ref={message} tabIndex={-1}>
        {error && !pending && (
          <Failure
            error={error}
            safe="Cancelling again is safe."
            next={
              ConnectError.from(error).code === Code.NotFound
                ? "This run has already ended, or this server no longer knows it."
                : undefined
            }
          />
        )}
      </div>
      {!over && !mayRun && !denied && (
        <Needs id={`${id}needs`} permission="run">
          Cancel run needs
        </Needs>
      )}
      <div className="buttons">
        <Button ref={close} onClick={() => dialog.current?.close()}>
          {/* Once the call has been sent nobody can promise that. */}
          {over || pending || error ? "Close" : "Keep running"}
        </Button>
        {!over && (
          <Button
            variant="danger"
            aria-disabled={off}
            aria-describedby={mayRun ? undefined : `${id}needs`}
            className="aria-disabled:opacity-60"
            onClick={() => off || onConfirm()}
          >
            {pending ? "Cancelling" : "Cancel run"}
          </Button>
        )}
      </div>
    </dialog>
  );
}
