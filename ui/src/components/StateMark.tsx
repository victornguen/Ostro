// State as a shape, a colour and a word: the word is required, so it always sits next to the mark.

const cross = { stroke: "#fff", strokeWidth: 1.6, strokeLinecap: "round" } as const;
const frame = { x: 0.75, y: 0.75, width: 10.5, height: 10.5, rx: 1.5, fill: "none", stroke: "currentColor" } as const;
const solid = <rect x="0.5" y="0.5" width="11" height="11" rx="1.5" fill="currentColor" />;

const MARKS = {
  done: (
    <>
      {solid}
      <path d="M3.1 6.3l1.9 1.9 3.9-4.2" fill="none" strokeLinejoin="round" {...cross} />
    </>
  ),
  fail: (
    <>
      {solid}
      <path d="M3.6 3.6l4.8 4.8M8.4 3.6L3.6 8.4" {...cross} />
    </>
  ),
  // The hatch is drawn to the square's edges, so that no clip path and no document-wide id are needed.
  run: (
    <>
      <path d="M1 3l2-2M1 7l6-6M3 11l8-8M7 11l4-4" stroke="currentColor" strokeWidth="1.7" />
      <rect {...frame} strokeWidth="1.5" />
    </>
  ),
  wait: (
    <rect
      x="1"
      y="1"
      width="10"
      height="10"
      rx="1.5"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.7"
      strokeDasharray="1.7 2.3"
      strokeLinecap="round"
    />
  ),
  end: (
    <>
      <rect {...frame} strokeWidth="1.5" />
      <path d="M2.5 9.5l7-7" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
    </>
  ),
};

export type Mark = keyof typeof MARKS;
export type Tone = "run" | "wait" | "fail" | "done" | "off";

// The colour usually follows the shape; a run that waits for a silent agent, for one, has the shape of running in the
// colour of waiting.
export function StateMark({
  mark,
  word,
  tone = mark === "end" ? "off" : mark,
  bare,
}: {
  mark: Mark;
  word: string;
  tone?: Tone;
  // The shape alone, for a place where the word is said beside it: the word is then its title.
  bare?: boolean;
}) {
  return (
    <span className={`state is-${tone}`} title={bare ? word : undefined} aria-hidden={bare || undefined}>
      <svg className="mark" viewBox="0 0 12 12" aria-hidden="true">
        {MARKS[mark]}
      </svg>
      {!bare && word}
    </span>
  );
}
