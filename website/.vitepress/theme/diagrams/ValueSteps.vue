<script setup lang="ts">
// A value by reference, from one worker to the next: decision record 0013. The steps are the numbered ones of the page.
import { computed, ref } from "vue";
import StateBadge from "../components/StateBadge.vue";
import { useWords } from "../words";
import { fold, nothing, written } from "./journal.ts";
import JournalStrip from "./JournalStrip.vue";
import { type Beat, usePlayer } from "./player.ts";
import Steps from "./Steps.vue";
import Wires from "./Wires.vue";

const TASKS = ["extract_orders", "order_total"];
const [first, second] = TASKS;
const FIELDS = ["uri", "version_id", "size", "checksum", "schema"];
type Doing = "none" | "ready" | "writes" | "asked" | "wrote" | "reads" | "read";
type Scene = { one: Doing; two: Doing; stored: boolean; knows: boolean };
const LOOK = { none: "none", ready: "ready", writes: "running", asked: "running", wrote: "done", reads: "running", read: "running" } as const;

const words = useWords();
const says = computed(() => words.value.value);
const stage = ref<HTMLElement>();
const wires = ref<InstanceType<typeof Wires>>();

const before = written(
  [
    [{ kind: "RunCreated" }, { kind: "RunStarted" }, { kind: "TaskReady", task: first }, { kind: "TaskAssigned", task: first, attempt: 1 }],
    [{ kind: "TaskRunning", task: first }],
  ],
);
const lines = [
  { id: "ask-one", from: "task-one", to: "agent-one" },
  { id: "write", from: "task-one", to: "storage" },
  { id: "head", from: "agent-one", to: "storage" },
  { id: "up-one", from: "agent-one", to: "leader" },
  { id: "journal", from: "leader", to: "journal", arrow: true },
  { id: "up-two", from: "agent-two", to: "leader" },
  { id: "ask-two", from: "task-two", to: "agent-two" },
  { id: "read", from: "task-two", to: "storage" },
];

const steps = (): Beat<Scene>[][] => {
  const { schema, answer, rows } = says.value.messages;
  const commits = { wire: "journal", label: words.value.life.messages.commit };
  return [
    [{ scene: { one: "writes" } }],
    [{ send: [{ wire: "ask-one", label: "write_url" }] }, { send: [{ wire: "ask-one", label: "URL", back: true }], scene: { one: "asked" } }],
    [
      { send: [{ wire: "write", label: "PUT" }], scene: { stored: true } },
      { send: [{ wire: "ask-one", label: schema }], scene: { one: "wrote" } },
    ],
    [{ send: [{ wire: "head", label: "HEAD" }] }, { send: [{ wire: "head", label: answer, back: true }], scene: { knows: true } }],
    [
      { send: [{ wire: "up-one", label: "Result" }] },
      {
        send: [commits],
        facts: [
          { kind: "TaskSucceeded", task: first, attempt: 1 },
          { kind: "TaskReady", task: second },
          { kind: "TaskAssigned", task: second, attempt: 1 },
        ],
      },
      {
        send: [
          { wire: "up-one", label: "Settled", back: true },
          { wire: "up-two", label: "Assign", back: true },
        ],
        scene: { one: "none", two: "ready" },
      },
    ],
    [
      { send: [{ wire: "up-two", label: "Accepted" }] },
      { send: [commits], facts: [{ kind: "TaskRunning", task: second }] },
      { send: [{ wire: "up-two", label: "Start", back: true }], scene: { two: "reads" } },
      { send: [{ wire: "ask-two", label: "read_url" }] },
      { send: [{ wire: "ask-two", label: "URL", back: true }] },
      { send: [{ wire: "read", label: "GET" }] },
      { send: [{ wire: "read", label: rows, back: true }], scene: { two: "read" } },
    ],
  ];
};

const { step, playing, facts, folded, scene, play, pause, go } = usePlayer<Scene>({
  steps,
  scene: { one: "none", two: "none", stored: false, knows: false },
  before,
  wires,
  stage,
  length: (at) => says.value.captions[at].text.length,
});
const view = computed(() => fold(folded.value));
const workers = computed(() => [
  { at: "one", task: first, doing: scene.value.one },
  { at: "two", task: second, doing: scene.value.two },
]);
</script>

<template>
  <Steps :label="says.label" :captions="says.captions" :step="step" :playing="playing" @go="go" @play="play()" @pause="pause">
    <div ref="stage" class="stage value-stage">
      <Wires ref="wires" :wires="lines" />
      <template v-for="worker in workers" :key="worker.at">
        <div class="process value-task" aria-hidden="true" :class="`is-${LOOK[worker.doing]}`" :style="{ gridArea: `t${worker.at}` }" :data-node="`task-${worker.at}`">
          <code>{{ worker.task }}</code>
          <span>{{ says.doing[worker.doing] }}</span>
        </div>
        <div class="part" aria-hidden="true" :style="{ gridArea: `a${worker.at}` }" :data-node="`agent-${worker.at}`">
          <strong>{{ words.life.agent }}</strong>
          <small>{{ says.workers[worker.at === "one" ? 0 : 1] }}</small>
          <small>{{ worker.at === "one" && scene.knows ? says.knows : " " }}</small>
        </div>
      </template>
      <div class="part value-storage" aria-hidden="true" data-node="storage">
        <strong>{{ words.reference.storage }}</strong>
        <div class="ref-table" :class="{ 'is-empty': !scene.stored }"><i v-for="n in 20" :key="n" /></div>
        <small>{{ scene.stored ? says.stored : says.empty }}</small>
      </div>
      <div class="part value-leader" aria-hidden="true" data-node="leader">
        <strong>{{ words.life.leader }}</strong>
        <div v-for="name in TASKS" :key="name" class="row">
          <code>{{ name }}</code>
          <StateBadge :state="(view.tasks[name] ?? nothing()).state" :word="words.states[(view.tasks[name] ?? nothing()).state]" />
        </div>
        <div class="value-ref" :class="{ 'is-shown': view.tasks[first]?.state === 'succeeded' }">
          <small>{{ says.reference }}</small>
          <code v-for="field in FIELDS" :key="field">{{ field }}</code>
        </div>
      </div>
      <JournalStrip :facts="facts" data-node="journal" />
    </div>
  </Steps>
</template>
