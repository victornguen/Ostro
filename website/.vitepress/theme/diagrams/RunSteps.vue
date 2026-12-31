<script setup lang="ts">
// The life of one run of `orders` in `examples/demo.py`. The order is the core's: `crates/core/src/leader/attempts.rs`.
import { computed, ref } from "vue";
import StateBadge from "../components/StateBadge.vue";
import { useWords } from "../words";
import { fold, nothing } from "./journal.ts";
import JournalStrip from "./JournalStrip.vue";
import { type Beat, usePlayer } from "./player.ts";
import Steps from "./Steps.vue";
import Wires from "./Wires.vue";

const TASKS = ["extract_orders", "order_total"];
const [first, second] = TASKS;
type Scene = { process: "none" | "ready" | "running" | "done"; of: string };

const words = useWords();
const says = computed(() => words.value.life.messages);
const stage = ref<HTMLElement>();
const wires = ref<InstanceType<typeof Wires>>();

const lines = [
  { id: "trigger", from: "trigger", to: "leader" },
  { id: "agent", from: "leader", to: "agent" },
  { id: "journal", from: "leader", to: "journal", arrow: true },
];

const steps = (): Beat<Scene>[][] => {
  const { trigger, reply, commit, assign, accepted, start, result, settled } = says.value;
  const commits = { wire: "journal", label: commit };
  const down = (label: string) => ({ wire: "agent", label });
  const up = (label: string) => ({ wire: "agent", label, back: true });
  return [
    [{ send: [{ wire: "trigger", label: trigger }] }],
    [
      {
        send: [commits],
        facts: [
          { kind: "RunCreated" },
          { kind: "RunStarted" },
          { kind: "TaskReady", task: first },
          { kind: "TaskAssigned", task: first, attempt: 1 },
        ],
      },
    ],
    [{ send: [{ wire: "trigger", label: reply, back: true }, down(assign)] }],
    [{ scene: { process: "ready", of: first } }, { send: [up(accepted)] }],
    [{ send: [commits], facts: [{ kind: "TaskRunning", task: first }] }, { send: [down(start)] }],
    [{ scene: { process: "running", of: first } }],
    [
      { scene: { process: "done", of: first } },
      { send: [up(result)] },
      {
        send: [commits],
        facts: [
          { kind: "TaskSucceeded", task: first, attempt: 1 },
          { kind: "TaskReady", task: second },
          { kind: "TaskAssigned", task: second, attempt: 1 },
        ],
      },
      { send: [down(settled)], scene: { process: "none", of: "" } },
    ],
    [
      { send: [down(assign)], scene: { process: "ready", of: second } },
      { send: [up(accepted)] },
      { send: [commits], facts: [{ kind: "TaskRunning", task: second }] },
      { send: [down(start)], scene: { process: "running", of: second } },
    ],
    [
      { scene: { process: "done", of: second } },
      { send: [up(result)] },
      { send: [commits], facts: [{ kind: "TaskSucceeded", task: second, attempt: 1 }, { kind: "RunFinished" }] },
      { send: [down(settled)], scene: { process: "none", of: "" } },
    ],
  ];
};

const { step, playing, facts, folded, scene, play, pause, go } = usePlayer<Scene>({
  steps,
  scene: { process: "none", of: "" },
  wires,
  stage,
  length: (at) => words.value.life.captions[at].text.length,
});
const view = computed(() => fold(folded.value));
const lit = computed(() => (step.value === 0 ? ["trigger"] : []));
</script>

<template>
  <Steps :label="words.life.label" :captions="words.life.captions" :step="step" :playing="playing" @go="go" @play="play()" @pause="pause">
    <div ref="stage" class="stage run-stage">
      <Wires ref="wires" :wires="lines" :lit="lit" />
      <div class="part run-trigger" aria-hidden="true" data-node="trigger">
        <strong>{{ words.life.trigger[0] }}</strong>
        <small>{{ words.life.trigger[1] }}</small>
      </div>
      <div class="part run-leader" aria-hidden="true" data-node="leader">
        <strong>{{ words.life.leader }}</strong>
        <small>{{ words.life.folded }}</small>
        <div class="rows">
          <div v-for="name in TASKS" :key="name" class="row">
            <code>{{ name }}</code>
            <StateBadge :state="(view.tasks[name] ?? nothing()).state" :word="words.states[(view.tasks[name] ?? nothing()).state]" />
          </div>
          <div class="row is-run">
            <span><code>orders</code></span>
            <StateBadge v-if="view.run !== 'none'" :state="view.run" :word="words.run[view.run]" />
            <span v-else class="none">–</span>
          </div>
        </div>
      </div>
      <div class="part run-agent" aria-hidden="true" data-node="agent">
        <strong>{{ words.life.agent }}</strong>
        <div class="host">
          <small>{{ words.life.host }}</small>
          <div class="process" :class="`is-${scene.process}`">
            <code>{{ scene.of || " " }}</code>
            <span>{{ words.life.process[scene.process] }}</span>
          </div>
        </div>
      </div>
      <JournalStrip :facts="facts" data-node="journal" />
    </div>
  </Steps>
</template>
