// "Trigger run": the run's key, a field for each parameter the flow declares, and the servers' own words when they refuse.
import { ConnectError } from "@connectrpc/connect";
import { useMutation } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { type FormEvent, useEffect, useId, useRef, useState } from "react";
import { isRefusal, trigger } from "../api/client";
import { buildParams, onlySchema, wholeParams } from "../api/params";
import type { FlowPage, FlowRow } from "../gen/console_pb";
import { LabelledField, ParamField } from "./ParamField";
import { Button } from "./ui/button";

const KEY_ERROR = "Needs a key.";
const DATE_ERROR = "This is not a complete date.";
const NO_ANSWER =
  "No answer from the server. Triggering again with the same key is safe: it returns the run if it was created.";
export const EXISTED = "This key already had a run.";

export function TriggerDialog({ flow, page, onClose }: { flow: FlowRow; page: FlowPage; onClose: () => void }) {
  const title = useId();
  const dialog = useRef<HTMLDialogElement>(null);
  const failure = useRef<HTMLDivElement>(null);
  const navigate = useNavigate();
  const [errors, setErrors] = useState<{ key?: string; whole?: string; params: Map<string, string> }>({
    params: new Map(),
  });
  const { mutate, isPending, error } = useMutation({ mutationFn: trigger });
  const whole = onlySchema(page.params, page.paramsJson);

  useEffect(() => {
    dialog.current?.showModal();
    dialog.current?.querySelector<HTMLElement>("[name=key]")?.focus();
  }, []);
  useEffect(() => {
    if (error) failure.current?.focus();
  }, [error]);
  // The first wrong field takes the focus, once it says what is wrong.
  useEffect(() => {
    if (errors.key || errors.whole || errors.params.size > 0)
      dialog.current?.querySelector<HTMLElement>("[aria-invalid=true]")?.focus();
  }, [errors]);

  function onSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (isPending) return;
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
          void navigate({ to: "/runs/$run", params: { run }, state: { note: existed ? EXISTED : undefined } });
        },
      },
    );
  }

  return (
    <dialog ref={dialog} className="dialog" aria-labelledby={title} onClose={onClose}>
      <form onSubmit={onSubmit} noValidate>
        <h2 id={title}>Trigger a run of {flow.id}</h2>
        <div className="fields">
          <LabelledField
            label="Key"
            hint="A key names one run. The same key returns the run that exists."
            required
            error={errors.key}
          >
            {(described) => <input type="text" name="key" autoComplete="off" spellCheck={false} {...described} />}
          </LabelledField>
          {page.params.map((param) => (
            <ParamField key={param.name} param={param} error={errors.params.get(param.name)} />
          ))}
          {whole && (
            <LabelledField
              label="Parameters"
              hint={`One JSON object. The flow's schema cannot be shown as fields: ${page.paramsJson}`}
              required={false}
              error={errors.whole}
            >
              {(described) => <textarea name="params" rows={5} spellCheck={false} placeholder="{}" {...described} />}
            </LabelledField>
          )}
        </div>
        <div role="alert" tabIndex={-1} ref={failure}>
          {error && !isPending && <Failure error={error} />}
        </div>
        <div className="buttons">
          <Button onClick={() => dialog.current?.close()}>Close</Button>
          {/* Not `disabled`: that would take the focus away from it while the servers answer. */}
          <Button type="submit" variant="primary" aria-disabled={isPending} className="aria-disabled:opacity-60">
            {isPending ? "Triggering" : "Trigger run"}
          </Button>
        </div>
      </form>
    </dialog>
  );
}

// A server that says no has said why. After anything else nobody knows whether the run was created.
function Failure({ error }: { error: Error }) {
  const { rawMessage } = ConnectError.from(error);
  if (isRefusal(error)) return <p className="refusal">{rawMessage}</p>;
  return (
    <div className="refusal">
      <p>{NO_ANSWER}</p>
      <p className="raw">{rawMessage}</p>
    </div>
  );
}
