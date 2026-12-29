// State as a shape, a colour and a word: the word is required, so it always sits next to the mark.

const ring = <circle cx="7" cy="7" r="5.75" />;

const MARKS = {
  done: (
    <>
      {ring}
      <path d="M4.6 7.2l1.7 1.7 3.2-3.6" />
    </>
  ),
  fail: (
    <>
      {ring}
      <path d="M5.1 5.1l3.8 3.8M8.9 5.1L5.1 8.9" />
    </>
  ),
  run: (
    <>
      <circle cx="7" cy="7" r="5.75" opacity="0.3" />
      <path d="M7 1.25a5.75 5.75 0 0 1 5.75 5.75" />
    </>
  ),
  wait: (
    <>
      {ring}
      <path d="M7 3.9V7l2.1 1.3" />
    </>
  ),
  end: (
    <>
      {ring}
      <path d="M2.95 11.05l8.1-8.1" />
    </>
  ),
  pause: (
    <>
      {ring}
      <path d="M5.4 4.9v4.2M8.6 4.9v4.2" />
    </>
  ),
};

export type Mark = keyof typeof MARKS;
export type Tone = "run" | "wait" | "fail" | "done" | "off";

// Work under way that is not simply running: told by its tone, and drawn apart from it so that the colour is not the
// only difference. Amber is an agent that is not connected, a link that is broken; grey is a run being cancelled, the
// ring of a cancelled one that has not closed yet.
const RUNS: Partial<Record<Tone, typeof MARKS.run>> = {
  wait: <path d="M5.4 4H4.2a3 3 0 0 0 0 6h1.2M8.6 4h1.2a3 3 0 0 1 0 6H8.6M8.1 2.2L5.9 11.8" />,
  off: (
    <>
      <circle cx="7" cy="7" r="5.75" strokeDasharray="2.6 2.42" />
      <path d="M2.95 11.05l8.1-8.1" />
    </>
  ),
};

// The colour usually follows the shape; a run that waits for a silent agent, for one, has the shape of running in the
// colour of waiting.
export function StateMark({
  mark,
  word,
  tone = mark === "end" ? "off" : mark === "pause" ? "wait" : mark,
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
      <svg
        className="mark"
        viewBox="0 0 14 14"
        aria-hidden="true"
        fill="none"
        stroke="currentColor"
        strokeWidth="1.5"
        strokeLinecap="round"
        strokeLinejoin="round"
      >
        {(mark === "run" && RUNS[tone]) || MARKS[mark]}
      </svg>
      {!bare && word}
    </span>
  );
}
