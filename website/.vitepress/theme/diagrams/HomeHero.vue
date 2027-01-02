<script setup lang="ts">
// The head of the home page: the journal as a ribbon, and above it the parts that follow it. A batch lands on the
// ribbon first, then light goes from its facts to what they change, and only then does that change. The ribbon never
// starts over: the loop is the next run of the same flow, and its `RunCreated` is what clears the parts.
import { computed, nextTick, onBeforeUnmount, onMounted, ref, shallowRef, watch } from "vue";
import Mark from "../components/Mark.vue";
import StateBadge from "../components/StateBadge.vue";
import { useMotion } from "../motion";
import { marked, useWords } from "../words";
import { CHAIN, CHAIN_RUN, type Fact, fold, MARKS, nothing, type State, type View, written } from "./journal.ts";

const words = useWords();
const { reduced } = useMotion();
const root = ref<HTMLElement>();
const scene = ref<HTMLElement>();
const KEPT = 16; // batches: more than the ribbon shows before it is lost in the dark
const newest = (all: Fact[]) => all.filter(({ batch }) => batch > all.at(-1)!.batch - KEPT);
const ended = () => newest(written([...CHAIN_RUN, ...CHAIN_RUN])); // the second run in this journal, as it ended
const facts = shallowRef<Fact[]>(ended());
const folded = shallowRef<Fact[]>(facts.value);
const view = computed(() => fold(folded.value));
const tasks = computed(() => CHAIN.map((name) => ({ name, ...(view.value.tasks[name] ?? nothing()) })));
// The attempt that the worker holds: assigned to it, or running there.
const held = ({ tasks }: View) => {
  const name = CHAIN.find((each) => ["assigned", "running"].includes(tasks[each]?.state));
  return name ? { name, ...tasks[name] } : undefined;
};
const work = computed(() => held(view.value));

// In the units of the picture, one of them 1em: the plates stand in a ring, so each line is straight.
const wires = [
  { from: "double", d: "M12.4 3.2H15.5", tip: "M14.9 2.6l.7.6-.7.6" },
  { from: "flaky", d: "M22 7V10.7", tip: "M21.4 10.1l.6.7.6-.7" },
  { from: "slow", d: "M15.6 14.4H12.5", tip: "M13.1 13.8l-.7.6.7.6" },
  { from: "double", d: "M6 7V10.7", tip: "M5.4 10.1l.6.7.6-.7" },
];
const TONES: Record<State, string> = { pending: "off", ready: "wait", assigned: "wait", running: "run", retryWait: "fail", succeeded: "done" };

// Where each batch lies follows from what was written after it, so nothing is measured.
const ROW = 2.7; // em: one fact
const GAP = 0.85;
const slabs = computed(() => {
  const found: Fact[][] = [];
  for (const fact of facts.value) {
    if (found.at(-1)?.[0].batch === fact.batch) found.at(-1)!.push(fact);
    else found.push([fact]);
  }
  let end = 0;
  return found
    .reverse()
    .map((batch, age) => {
      const at = end - batch.length * ROW;
      end = at - GAP;
      return { batch, id: batch[0].batch, at, light: [1, 0.42, 0.2][age] ?? 0.08 };
    })
    .reverse();
});

type Beam = { key: string; tone: string; line: string };
const beams = ref<Beam[]>([]);
const part = (name: string) => scene.value?.querySelector<HTMLElement>(`[data-part="${name}"]`);

// What the new facts change is told by folding them, and each change is lit from the last fact that speaks of it.
function changes(now: Fact[], batch: number) {
  const [was, is] = [view.value, fold(now)];
  const added = now.filter((fact) => fact.batch === batch);
  const differ = (a: unknown, b: unknown) => JSON.stringify(a) !== JSON.stringify(b);
  const from = (speaks: (fact: Fact) => boolean) => added.filter(speaks).at(-1);
  const found: { to: string; fact?: Fact }[] = [];
  if (was.run !== is.run) found.push({ to: "run", fact: from(({ task }) => !task) });
  // A new run clears the other tasks: that is the whole picture's change, and no fact speaks of them one by one.
  for (const name of CHAIN)
    if (differ(was.tasks[name], is.tasks[name])) found.push({ to: name, fact: from(({ task }) => task === name) });
  if (differ(held(was), held(is))) found.push({ to: "worker", fact: from(({ task }) => !!task) });
  return found.flatMap(({ to, fact }) => (fact ? [{ to, fact }] : []));
}

function light(changed: { to: string; fact: Fact }[]) {
  const origin = scene.value?.getBoundingClientRect();
  if (!origin) return;
  beams.value = changed.flatMap(({ to, fact }) => {
    const a = part(`fact-${fact.seq}`)?.getBoundingClientRect();
    const target = part(to);
    if (!a || !target?.getClientRects().length) return []; // a part that this width does not show
    const b = target.getBoundingClientRect();
    const [x, y] = [b.left - a.left, b.top - a.top];
    const line = `width:${Math.hypot(x, y)}px;transform:translate(${a.left - origin.left}px,${a.top - origin.top}px) rotate(${Math.atan2(y, x)}rad)`;
    return [{ key: `${fact.seq}-${to}`, tone: MARKS[fact.kind] ?? "run", line }];
  });
}
const flash = (name: string) =>
  part(name)
    ?.parentElement?.querySelector(".flash")
    ?.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 900, easing: "cubic-bezier(0.23, 1, 0.32, 1)" });

const visible = ref(false);
const active = computed(() => visible.value && !reduced.value);
let gone = false;
let stories = 0;
let sight: IntersectionObserver | undefined;
const look = () => {
  const rect = root.value?.getBoundingClientRect();
  visible.value = !document.hidden && !!rect && rect.bottom > 0 && rect.top < innerHeight;
};

const wait = (ms: number) => new Promise((done) => setTimeout(done, ms));
const whenActive = () =>
  active.value
    ? undefined
    : new Promise<void>((done) => {
        const stop = watch(active, (now) => {
          if (!now) return;
          stop();
          done();
        });
      });

async function run() {
  await wait(1600);
  while (!gone) {
    const story = stories;
    const over = () => gone || story !== stories;
    for (const batch of CHAIN_RUN) {
      await whenActive();
      if (over()) break;
      const all = [...facts.value, ...written([batch], facts.value)];
      const last = all.at(-1)!.batch;
      const changed = changes(all, last);
      facts.value = newest(all);
      await nextTick();
      scene.value?.querySelector(`[data-batch="${last}"]`)?.animate(
        [
          { opacity: 0, transform: "translate3d(5em, 1em, 9em)" },
          { opacity: 1, transform: "translate3d(0, 0, 4em)", offset: 0.45 },
          { opacity: 1, transform: "none" },
        ],
        { duration: 620, easing: "cubic-bezier(0.3, 0, 0.2, 1)" },
      );
      flash("leader");
      await wait(700);
      if (over()) break;
      light(changed);
      await wait(380);
      if (over()) break;
      folded.value = facts.value;
      for (const { to } of changed) flash(to);
      await wait(batch.some(({ kind }) => kind === "TaskRunning" || kind === "TaskFailed") ? 900 : 620);
      beams.value = [];
    }
    if (!over()) await wait(3200);
  }
}

// Reduced: the run as it ended, and nothing goes on.
watch(reduced, (less) => {
  if (!less) return;
  stories++;
  beams.value = [];
  facts.value = folded.value = ended();
});

onMounted(() => {
  sight = new IntersectionObserver(look);
  if (root.value) sight.observe(root.value);
  document.addEventListener("visibilitychange", look);
  void run();
});
onBeforeUnmount(() => {
  gone = true;
  sight?.disconnect();
  document.removeEventListener("visibilitychange", look);
});
</script>

<template>
  <header ref="root" class="hero on-shell">
    <div class="hero-in">
      <div class="hero-text"><slot /></div>
      <p class="hero-note" v-html="marked(words.hero.note)" />
    </div>
    <div ref="scene" class="scene" role="img" :aria-label="words.hero.alt">
      <div class="plane">
        <div class="bed"><span class="bed-name">{{ words.journal }}</span></div>
        <div v-for="slab in slabs" :key="slab.id" class="slab-at" :style="{ transform: `translateY(${slab.at}em)` }">
          <div class="slab" :data-batch="slab.id">
            <div class="slab-light" :style="{ opacity: slab.light }">
              <i v-for="fact in slab.batch" :key="fact.seq" :class="`lit-${MARKS[fact.kind] ?? 'note'}`" />
            </div>
            <div v-for="fact in slab.batch" :key="fact.seq" class="fact" :class="`lit-${MARKS[fact.kind] ?? 'note'}`">
              <Mark :mark="MARKS[fact.kind] ?? 'note'" />
              <span class="fact-kind">{{ fact.kind }}</span>
              <span class="fact-of">{{ fact.task }}<template v-if="fact.attempt"> #{{ fact.attempt }}</template></span>
              <span class="fact-seq">{{ fact.seq }}</span>
              <i class="anchor" :data-part="`fact-${fact.seq}`" />
            </div>
          </div>
        </div>

        <div class="unit unit-worker">
          <div class="unit-shadow" />
          <div class="unit-pool" :class="`lit-${work ? TONES[work.state] : 'off'}`" :style="{ opacity: work ? 1 : 0 }" />
          <div class="unit-face">
            <i class="anchor" data-part="worker" />
            <i class="flash" />
            <svg class="unit-icon" viewBox="0 0 24 24"><path d="M6.5 6.5h11v11h-11zM10 3v3.5M14 3v3.5M10 17.5V21M14 17.5V21M3 10h3.5M3 14h3.5M17.5 10H21M17.5 14H21" /></svg>
            <span class="unit-name">{{ words.hero.worker }}</span>
            <span class="unit-line">
              <code v-if="work">{{ work.name }} #{{ work.attempt }}</code>
              <template v-else>{{ words.hero.idle }}</template>
            </span>
            <StateBadge v-if="work" :state="work.state" :word="words.states[work.state]" />
          </div>
        </div>

        <div class="unit unit-flow">
          <div class="unit-shadow" />
          <div class="unit-pool lit-done" :style="{ opacity: view.run === 'succeeded' ? 1 : 0 }" />
          <div class="unit-pool lit-run" :style="{ opacity: view.run === 'running' ? 1 : 0 }" />
          <div class="unit-face">
            <div class="flow-head">
              <span>{{ words.hero.flow }} <code>chain</code></span>
              <span class="args">n=3, seconds=1</span>
              <span class="flow-run">
                <i class="anchor" data-part="run" />
                <StateBadge :state="view.run === 'succeeded' ? 'succeeded' : view.run === 'running' ? 'running' : 'pending'" :word="words.run[view.run]" />
              </span>
            </div>
          </div>
          <svg class="flow-wires" viewBox="0 0 28 17.6">
            <g v-for="wire in wires" :key="wire.d">
              <path :d="wire.d + wire.tip" />
              <!-- A line is lit once the value that travels along it exists. -->
              <path class="over" :class="{ 'is-lit': view.tasks[wire.from]?.state === 'succeeded' }" :d="wire.d + wire.tip" />
            </g>
          </svg>
          <div v-for="task in tasks" :key="task.name" class="plate" :class="`at-${task.name}`">
            <i class="plate-light" :class="`lit-${TONES[task.state]}`" :style="{ opacity: task.state === 'pending' ? 0 : task.state === 'succeeded' ? 0.72 : 1 }" />
            <div class="plate-face">
              <i class="anchor" :data-part="task.name" />
              <i class="flash" />
              <span class="plate-name">{{ task.name }}</span>
              <StateBadge :state="task.state" :word="words.states[task.state]" />
              <span class="plate-more">
                <template v-if="task.value">{{ words.returned }} <b>{{ task.value }}</b></template>
                <template v-else-if="task.state === 'retryWait'"><Mark mark="fail" />{{ words.attemptFailed(task.failed) }}</template>
                <template v-else-if="task.attempt">{{ words.attempt(task.attempt) }}</template>
              </span>
            </div>
          </div>
        </div>

        <!-- What the row of the lease holds. Each batch renews it in its own transaction, so it changes as the batch lands. A new journal's first leader has epoch 1. -->
        <div class="unit unit-leader">
          <div class="unit-shadow" />
          <div class="unit-face">
            <i class="anchor" data-part="leader" />
            <i class="flash" />
            <svg class="unit-icon" viewBox="0 0 24 24"><path d="M4 20l1-4.5L16.5 4 20 7.5 8.5 19zM14 6.5l3.5 3.5M12.5 20H20" /></svg>
            <span class="unit-name">{{ words.hero.leader }}</span>
            <span class="unit-line">{{ words.hero.lease(facts.at(-1)!.batch) }}</span>
            <span class="unit-epoch">{{ words.failover.epoch }} 1</span>
          </div>
        </div>
      </div>
      <div class="haze" />
      <div class="beams">
        <div v-for="beam in beams" :key="beam.key" class="beam" :class="`lit-${beam.tone}`" :style="beam.line"><i /></div>
      </div>
    </div>
  </header>
</template>
