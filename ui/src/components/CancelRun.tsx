// "Cancel run": the question, and what the servers said to it.
import { ConnectError } from "@connectrpc/connect";
import { useMutation } from "@tanstack/react-query";
import { useEffect, useId, useRef, useState } from "react";
import { cancel, isRefusal } from "../api/client";
import { type RunRow, RunState } from "../gen/console_pb";
import { Button } from "./ui/button";

export function CancelRun({ row }: { row: RunRow }) {
  const [open, setOpen] = useState(false);
  const opener = useRef<HTMLButtonElement>(null);
  const { mutate, reset, isPending, isSuccess, error } = useMutation({
    mutationFn: cancel,
    // Also when the dialog was closed meanwhile: that the run goes on must not pass unseen.
    onError: () => setOpen(true),
  });
  const under = isPending || isSuccess;
  // Once the run says that it is cancelling or ended, that is its state and there is nothing left to ask for. The
  // dialog stays until it is closed, with what it has to say.
  const cancellable = row.state === RunState.QUEUED || row.state === RunState.RUNNING;
  function onClose() {
    setOpen(false);
    // The browser gives the focus back by itself only if the button had it: in Safari a click does not focus one.
    opener.current?.focus();
  }
  function ask() {
    if (under) return;
    reset();
    setOpen(true);
  }
  return (
    <>
      {cancellable && (
        // Not `disabled`: the focus comes back to it when the dialog closes.
        <Button ref={opener} variant="danger" aria-disabled={under} className="aria-disabled:opacity-60" onClick={ask}>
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
          row={row}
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
  row: RunRow;
  pending: boolean;
  done: boolean;
  error: Error | null;
  onConfirm: () => void;
  onClose: () => void;
}) {
  const { row, pending, done, error, onConfirm, onClose } = props;
  const id = useId();
  const dialog = useRef<HTMLDialogElement>(null);
  const message = useRef<HTMLDivElement>(null);
  useEffect(() => dialog.current?.showModal(), []);
  // Closed as a person would close it, so that the focus goes back too.
  useEffect(() => {
    if (done) dialog.current?.close();
  }, [done]);
  useEffect(() => {
    if (error) message.current?.focus();
  }, [error]);
  return (
    <dialog
      ref={dialog}
      className="dialog"
      aria-labelledby={`${id}title`}
      aria-describedby={`${id}what`}
      onClose={onClose}
    >
      <h2 id={`${id}title`}>
        Cancel run {row.key} of {row.flow}?
      </h2>
      <p id={`${id}what`} className="fields">
        Tasks that have not started will not run. Running tasks are told to stop.
      </p>
      {error && (
        <div role="alert" ref={message} tabIndex={-1} className="refusal">
          {isRefusal(error) ? (
            ConnectError.from(error).rawMessage
          ) : (
            <>
              <p>No answer from the server. Cancelling again is safe.</p>
              <p className="raw">{ConnectError.from(error).rawMessage}</p>
            </>
          )}
        </div>
      )}
      <div className="buttons">
        <Button onClick={() => dialog.current?.close()}>Close</Button>
        <Button
          variant="danger"
          aria-disabled={pending}
          className="aria-disabled:opacity-60"
          onClick={() => pending || onConfirm()}
        >
          {pending ? "Cancelling" : "Cancel run"}
        </Button>
      </div>
    </dialog>
  );
}
