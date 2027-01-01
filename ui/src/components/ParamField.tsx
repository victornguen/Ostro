// One field of the "Trigger run" dialog. The form reads the fields by name when it is sent, so they keep no state here;
// only a date field keeps what it holds, to say how it is sent.
import { type ReactNode, useId, useState } from "react";
import { DATETIME_FORM, type ParamField as Field, paramField, typeWords } from "../api/params";
import type { Param } from "../gen/console_pb";

// What the type alone does not say of how a value is written.
const FORMS: Partial<Record<Field["input"], string>> = {
  datetime: `, written ${DATETIME_FORM}`,
  json: ", as JSON",
};

const capital = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);

function whenEmpty({ input, fallback, required }: Field): string {
  if (input === "bool") return fallback === "true" ? " Ticked by default." : "";
  if (fallback !== undefined) return ` ${fallback === "" ? "Empty text" : fallback} if left empty.`;
  return required ? "" : " None if left empty.";
}

type Described = { id: string; "aria-describedby": string; "aria-invalid": boolean; "aria-required": boolean };

// A label, the field, what it takes, and what is wrong with what was typed.
export function LabelledField({
  label,
  hint,
  required,
  only,
  error,
  children,
}: {
  label: string;
  hint: ReactNode;
  required: boolean;
  // Of its form: that it is required need not be written beside it.
  only?: boolean;
  error?: string;
  children: (described: Described) => ReactNode;
}) {
  const id = useId();
  return (
    <div className="field">
      <label htmlFor={id}>
        {label} {required && !only && <span className="required">required</span>}
      </label>
      {children({
        id,
        "aria-describedby": `${id}hint${error ? ` ${id}error` : ""}`,
        "aria-invalid": error !== undefined,
        "aria-required": required,
      })}
      <p id={`${id}hint`} className="hint">
        {hint}
      </p>
      {error && (
        <p id={`${id}error`} className="wrong">
          {error}
        </p>
      )}
    </div>
  );
}

// `value` is what the field starts with, in the form it is typed in.
export function ParamField({ param, value, error }: { param: Param; value?: string; error?: string }) {
  const field = paramField(param);
  const { name, input, fallback, required, choices } = field;
  // A browser shows a date in the reader's own order, which is not the one that is sent.
  const [date, setDate] = useState(value ?? "");
  const sent = input === "date" ? ` Sent as ${date || "YYYY-MM-DD"}.` : "";
  const hint = `${capital(typeWords(param.typeJson))}${FORMS[input] ?? ""}.${whenEmpty(field)}${sent}`;
  return (
    <LabelledField label={name} hint={hint} required={required && input !== "bool"} error={error}>
      {(described) => {
        const shared = { ...described, name: `param:${name}`, autoComplete: "off", spellCheck: false };
        const { "aria-required": _, ...tick } = described;
        switch (input) {
          case "bool":
            return (
              <input type="checkbox" {...tick} name={shared.name} defaultChecked={(value ?? fallback) === "true"} />
            );
          case "choice":
            return (
              <select {...shared} defaultValue={value ?? ""}>
                <option value="">
                  {required ? "Choose one" : fallback === undefined ? "None" : `Default: ${fallback}`}
                </option>
                {choices.map((choice) => (
                  <option key={choice} value={choice}>
                    {choice}
                  </option>
                ))}
              </select>
            );
          case "json":
            return <textarea {...shared} rows={3} placeholder={fallback} defaultValue={value} />;
          case "date":
            // The browser shows its own pattern in place of a placeholder; the default is in the hint.
            return (
              <input
                type="date"
                max="9999-12-31"
                defaultValue={value}
                onChange={(event) => setDate(event.target.value)}
                {...shared}
              />
            );
          default:
            // Not a number field: a browser empties one that holds no number, and the default would be sent unseen.
            return (
              <input
                type="text"
                inputMode={
                  input === "int" ? "numeric" : input === "float" || input === "decimal" ? "decimal" : undefined
                }
                placeholder={fallback}
                defaultValue={value}
                {...shared}
              />
            );
        }
      }}
    </LabelledField>
  );
}
