// "Trigger run", and "Run again" on a run's page: the run's key, a field for each parameter the flow declares, and the servers' own words when they refuse.
import { ConnectError } from "@connectrpc/connect";
import { useMutation } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { type FormEvent, useEffect, useId, useRef, useState } from "react";
import { isDenied, isRefusal, trigger } from "../api/client";
import { useMay } from "../api/me";
import { buildParams, onlySchema, prefill, wholeParams } from "../api/params";
import type { FlowPage, FlowRow } from "../gen/console_pb";
import { Failure } from "./Failure";
import { Needs } from "./Needs";
import { LabelledField, ParamField } from "./ParamField";
import { Button } from "./ui/button";

const KEY_ERROR = "Needs a key.";
const DATE_ERROR = "This is not a complete date.";
const SAFE = "Triggering again with the same key is safe: it returns the run if it was created.";

type Errors = { key?: string; whole?: string; params: Map<string, string> };

// The key of a run that is run again, so that nobody has to think one up. Not `randomUUID`, which a page served over
// plain HTTP from another host than the reader's own does not have.
const freshKey = () =>
  `again-${Array.from(crypto.getRandomValues(new Uint8Array(6)), (byte) => byte.toString(16).padStart(2, "0")).join("")}`;

// A refusal that begins with a field's name, "key: ...", belongs at that field. Undefined: to none, or no refusal.
function atField(error: Error | null, page: FlowPage, whole: boolean): Errors | undefined {
  if (!error || !isRefusal(error)) return undefined;
  const { rawMessage } = ConnectError.from(error);
  const name = rawMessage.slice(0, Math.max(0, rawMessage.indexOf(":")));
  if (name === "key") return { key: rawMessage, params: new Map() };
  if (name === "params" && whole) return { whole: rawMessage, params: new Map() };
  return page.params.some((param) => param.name === name) ? { params: new Map([[name, rawMessage]]) } : undefined;
}

// The run that "Run again" was pressed on, as its page had it then. Its parameters, as recorded, fill the fields.
export type From = {
  run: string;
  // Empty where the page has none to show.
  key: string;
  params: string;
  scheduled: boolean;
  partition?: string;
};

// A key or a partition in a sentence. It goes to the next line as a whole, with what closes it, and breaks inside only
// where it is longer than a line: an inline block does both, which `nowrap` would not.
const Value = ({ text, then }: { text: string; then: string }) => (
  <span className="inline-block">
    <span className="mono">{text}</span>
    {then}
  </span>
);

type DialogProps = {
  flow: FlowRow;
  page: FlowPage;
  // Stays as it was given for as long as the dialog is open.
  from?: From;
  onClose: () => void;
};

export function TriggerDialog({ flow, page, from, onClose }: DialogProps) {
  const title = useId();
  const note = useId();
  const needs = useId();
  const mayRun = useMay("run");
  const dialog = useRef<HTMLDialogElement>(null);
  const failure = useRef<HTMLDivElement>(null);
  const navigate = useNavigate();
  const [errors, setErrors] = useState<Errors>({ params: new Map() });
  const { mutate, isPending, error } = useMutation({ mutationFn: trigger });
  const off = isPending || !mayRun;
  // The servers have just said it.
  const denied = error !== null && isDenied(error);
  const whole = onlySchema(page.params, page.paramsJson);
  // One for each opening: pressing twice, or again after no answer, makes one run.
  const [minted] = useState(() => (from ? freshKey() : undefined));
  // As the dialog was opened: a later answer changes nothing in what has been filled in and typed over.
  const [filled] = useState(() => (from && !whole ? prefill(page.params, from.params) : undefined));

  useEffect(() => {
    dialog.current?.showModal();
    const key = dialog.current?.querySelector<HTMLInputElement>("[name=key]");
    key?.focus();
    // Typing replaces a key that was filled in.
    key?.select();
  }, []);
  // With the flow's page as it is when the refusal comes: a later answer moves no focus.
  // biome-ignore lint/correctness/useExhaustiveDependencies: see above
  useEffect(() => {
    if (!error) return;
    const placed = atField(error, page, whole);
    if (placed) setErrors(placed);
    else failure.current?.focus();
  }, [error]);
  // The first wrong field takes the focus, once it says what is wrong.
  useEffect(() => {
    if (errors.key || errors.whole || errors.params.size > 0)
      dialog.current?.querySelector<HTMLElement>("[aria-invalid=true]")?.focus();
  }, [errors]);

  function onSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (off) return;
    const typed = new FormData(event.currentTarget);
    const read = (name: string) => typed.get(name) as string | null;
    const key = read("key") ?? "";
    const params = buildParams(page.params, (name) => read(`param:${name}`));
    // A date that is half typed or does not exist reads as empty, and would be sent as the default unseen.
    for (const field of event.currentTarget.elements)
      if (field instanceof HTMLInputElement && field.validity.badInput)
        params.errors.set(field.name.slice("param:".length), DATE_ERROR);
    const object = whole ? wholeParams(read("params") ?? "") : params;
    const wrong = {
      key: key.trim() ? undefined : KEY_ERROR,
      whole: "error" in object ? object.error : undefined,
      params: params.errors,
    };
    setErrors(wrong);
    if (wrong.key || !("json" in object) || params.errors.size > 0) return;
    mutate(
      { flow: flow.id, key, paramsJson: object.json },
      {
        // Not called once the dialog is closed: a person who left it is not taken to the run.
        onSuccess: ({ run, existed }) => {
          onClose();
          void navigate({ to: "/runs/$run", params: { run }, state: { triggered: existed ? "existed" : "new" } });
        },
      },
    );
  }

  return (
    <dialog
      ref={dialog}
      className="dialog"
      aria-labelledby={title}
      aria-describedby={from ? note : undefined}
      onClose={onClose}
    >
      <form onSubmit={onSubmit} noValidate>
        <h2 id={title}>{from ? `Run ${flow.id} again` : `Trigger a run of ${flow.id}`}</h2>
        {from && (
          <div className="from" id={note}>
            <p>
              A new run of {flow.id}, on the flow's current version, with the parameters of run{" "}
              <Value text={from.key || from.run} then="." />
              {from.scheduled && " It is a manual run: it does not replace the scheduled one"}
              {from.scheduled &&
                (from.partition === undefined ? (
                  "."
                ) : from.partition === from.key ? (
                  // Every run that the schedule made: the partition has been said, as its key.
                  ", and its tasks get no partition."
                ) : (
                  <>
                    , and its tasks get no partition (the scheduled run's was <Value text={from.partition} then=")." />
                  </>
                ))}
            </p>
            {filled?.unfit.map(({ name, said }) => (
              <p key={name}>
                <strong>{name}</strong> {said}.
              </p>
            ))}
          </div>
        )}
        <div className="fields">
          <LabelledField
            label="Key"
            hint="A key names one run. The same key returns the run that exists."
            required
            error={errors.key}
          >
            {(described) => (
              <input
                type="text"
                name="key"
                autoComplete="off"
                spellCheck={false}
                className="mono"
                defaultValue={minted}
                {...described}
              />
            )}
          </LabelledField>
          {page.params.map((param) => (
            <ParamField
              key={param.name}
              param={param}
              value={filled?.values.get(param.name)}
              error={errors.params.get(param.name)}
            />
          ))}
          {whole && (
            <LabelledField
              label="Parameters"
              hint={`One JSON object. The flow's schema cannot be shown as fields: ${page.paramsJson}`}
              required={false}
              error={errors.whole}
            >
              {(described) => (
                <textarea
                  name="params"
                  rows={5}
                  spellCheck={false}
                  placeholder="{}"
                  defaultValue={from?.params}
                  {...described}
                />
              )}
            </LabelledField>
          )}
        </div>
        <div role="alert" id={denied ? needs : undefined} tabIndex={-1} ref={failure}>
          {error && !isPending && !atField(error, page, whole) && <Failure error={error} safe={SAFE} />}
        </div>
        {!mayRun && !denied && (
          <Needs id={needs} permission="run">
            Triggering a run needs
          </Needs>
        )}
        <div className="buttons">
          <Button onClick={() => dialog.current?.close()}>Close</Button>
          {/* Not `disabled`: that would take the focus away from it while the servers answer. */}
          <Button
            type="submit"
            variant="primary"
            aria-disabled={off}
            aria-describedby={mayRun ? undefined : needs}
            className="aria-disabled:opacity-60"
          >
            {from ? (isPending ? "Starting" : "Run again") : isPending ? "Triggering" : "Trigger run"}
          </Button>
        </div>
      </form>
    </dialog>
  );
}
