<script setup lang="ts">
// The head of the home page. The tape under it never starts over: the loop is the next run of the same flow, and its
// `RunCreated` is what clears the picture above.
import { computed, onBeforeUnmount, onMounted, ref, shallowRef, watch } from "vue";
import Mark from "../components/Mark.vue";
import StateBadge from "../components/StateBadge.vue";
import { useMotion } from "../motion";
import { marked, useWords } from "../words";
import { CHAIN, CHAIN_RUN, type Fact, fold, nothing, written } from "./journal.ts";
import JournalStrip from "./JournalStrip.vue";
import Wires from "./Wires.vue";

const words = useWords();
const { reduced } = useMotion();
const root = ref<HTMLElement>();
const facts = shallowRef<Fact[]>(written(CHAIN_RUN));
const folded = shallowRef<Fact[]>(facts.value);
const view = computed(() => fold(folded.value));
const tasks = computed(() => CHAIN.map((name) => ({ name, ...(view.value.tasks[name] ?? nothing()) })));

const wires = [
  { id: "double-flaky", from: "double", to: "flaky", arrow: true },
  { id: "flaky-slow", from: "flaky", to: "slow", arrow: true },
  { id: "slow-total", from: "slow", to: "total", arrow: true },
  { id: "double-total", from: "double", to: "total", around: true, arrow: true },
];
// A line fills once the value that travels along it exists.
const lit = computed(() => wires.filter(({ from }) => view.value.tasks[from]?.state === "succeeded").map(({ id }) => id));

const KEPT = 13; // batches: more than any screen shows
const visible = ref(false);
const active = computed(() => visible.value && !reduced.value);
let gone = false;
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
  await wait(1300);
  while (!gone) {
    for (const batch of CHAIN_RUN) {
      await whenActive();
      if (gone) return;
      const all = [...facts.value, ...written([batch], facts.value)];
      const last = all.at(-1)!.batch;
      facts.value = all.filter((fact) => fact.batch > last - KEPT);
      await wait(360 + 70 * batch.length);
      folded.value = facts.value;
      await wait(batch.some(({ kind }) => kind === "TaskRunning" || kind === "TaskFailed") ? 760 : 420);
    }
    await wait(2400);
  }
}

// Reduced: the run as it ended, and nothing goes on.
watch(reduced, (less) => {
  if (less) facts.value = folded.value = written(CHAIN_RUN);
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
      <div class="hero-run" role="img" :aria-label="words.hero.alt">
        <div class="hero-run-head">
          <span>{{ words.hero.flow }} <code>chain</code></span>
          <span class="args">n=3, seconds=1</span>
          <StateBadge :state="view.run === 'succeeded' ? 'succeeded' : view.run === 'running' ? 'running' : 'pending'" :word="words.run[view.run]" />
        </div>
        <div class="stage hero-stage">
          <Wires :wires="wires" :lit="lit" />
          <div v-for="task in tasks" :key="task.name" class="plate" :class="{ 'is-running': task.state === 'running' }" :data-node="task.name">
            <span class="plate-name">{{ task.name }}</span>
            <StateBadge :state="task.state" :word="words.states[task.state]" />
            <span class="plate-more">
              <template v-if="task.value">{{ words.returned }} <b>{{ task.value }}</b></template>
              <template v-else-if="task.state === 'retryWait'"><Mark mark="fail" />{{ words.attemptFailed(task.failed) }}</template>
              <template v-else-if="task.attempt">{{ words.attempt(task.attempt) }}</template>
            </span>
          </div>
        </div>
        <p class="hero-note" v-html="marked(words.hero.note)" />
      </div>
    </div>
    <JournalStrip :facts="facts" still aria-hidden="true" />
  </header>
</template>
