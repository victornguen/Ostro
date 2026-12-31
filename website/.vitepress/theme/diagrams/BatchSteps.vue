<script setup lang="ts">
// Decide, commit, then tell: `crates/server/src/leader.rs`. A batch holds its facts and what may leave after them.
import { computed, ref } from "vue";
import Mark from "../components/Mark.vue";
import { useWords } from "../words";
import { MARKS, type Said, written } from "./journal.ts";
import JournalStrip from "./JournalStrip.vue";
import { type Beat, usePlayer } from "./player.ts";
import Steps from "./Steps.vue";
import Wires from "./Wires.vue";

// `left` counts the messages that are gone.
type Batch = { phase: "open" | "writing" | "committed" | "sent"; facts: Said[]; held: string[]; left?: number };
type Scene = { one?: Batch; two?: Batch };

const words = useWords();
const says = computed(() => words.value.batch);
const stage = ref<HTMLElement>();
const wires = ref<InstanceType<typeof Wires>>();

const TRIGGERED: Said[] = [
  { kind: "RunCreated" },
  { kind: "RunStarted" },
  { kind: "TaskReady", task: "double" },
  { kind: "TaskAssigned", task: "double", attempt: 1 },
];
const ENDED: Said[] = [{ kind: "TaskSucceeded", task: "order_total", attempt: 1 }, { kind: "RunFinished" }];
const STARTED: Said[] = [{ kind: "TaskRunning", task: "slow" }];
const before = written(
  [[{ kind: "TaskRunning", task: "order_total" }], [{ kind: "TaskAssigned", task: "slow", attempt: 1 }]],
  [{ kind: "RunCreated", seq: 203, batch: 0 }],
);
const lines = [
  { id: "client", from: "client", to: "leader" },
  { id: "agent", from: "agent", to: "leader" },
  { id: "journal", from: "leader", to: "journal", arrow: true },
];

const steps = (): Beat<Scene>[][] => {
  const { trigger, reply, commit } = words.value.life.messages;
  const commits = { wire: "journal", label: commit };
  const all = { facts: [...TRIGGERED, ...ENDED], held: [reply, "Assign", "Settled"] };
  const next = { facts: STARTED, held: ["Start"] };
  return [
    [
      { send: [{ wire: "client", label: trigger }], scene: { one: { phase: "open", facts: TRIGGERED, held: [reply, "Assign"] } } },
      { send: [{ wire: "agent", label: "Result" }], scene: { one: { phase: "open", ...all } } },
    ],
    [
      { scene: { one: { phase: "writing", ...all } } },
      { send: [{ wire: "agent", label: "Accepted" }], scene: { two: { phase: "open", ...next } } },
      { send: [commits], facts: all.facts, scene: { one: { phase: "committed", ...all } } },
    ],
    [
      { send: [{ wire: "client", label: reply, back: true }], scene: { one: { phase: "committed", ...all, left: 1 } } },
      { send: [{ wire: "agent", label: "Assign", back: true }], scene: { one: { phase: "committed", ...all, left: 2 } } },
      { send: [{ wire: "agent", label: "Settled", back: true }], scene: { one: { phase: "sent", ...all, left: 3 } } },
    ],
    [
      { scene: { two: { phase: "writing", ...next } } },
      { send: [commits], facts: STARTED, scene: { two: { phase: "committed", ...next } } },
      { send: [{ wire: "agent", label: "Start", back: true }], scene: { two: { phase: "sent", ...next, left: 1 } } },
    ],
  ];
};

const { step, playing, facts, scene, play, pause, go } = usePlayer<Scene>({
  steps,
  scene: {},
  before,
  wires,
  stage,
  length: (at) => says.value.captions[at].text.length,
});
</script>

<template>
  <Steps :label="says.label" :captions="says.captions" :step="step" :playing="playing" @go="go" @play="play()" @pause="pause">
    <div ref="stage" class="stage batch-stage">
      <Wires ref="wires" :wires="lines" />
      <div class="part batch-client" aria-hidden="true" data-node="client">
        <strong>{{ says.client }}</strong>
      </div>
      <div class="part batch-leader" aria-hidden="true" data-node="leader">
        <strong>{{ words.life.leader }}</strong>
        <div class="trays">
          <div v-for="(batch, slot) in [scene.one, scene.two]" :key="slot" class="tray" :class="batch ? `is-${batch.phase}` : 'is-gone'">
            <small>{{ batch ? says.phases[batch.phase] : says.none }}</small>
            <div class="tray-facts">
              <span v-for="(fact, index) in batch?.facts" :key="index"><Mark :mark="MARKS[fact.kind] ?? 'note'" />{{ fact.kind }}</span>
            </div>
            <div v-if="batch" class="tray-held">
              <small>{{ says.held[batch.phase] }}</small>
              <span v-for="(message, index) in batch.held" :key="message" :class="{ 'has-left': index < (batch.left ?? 0) }">{{ message }}</span>
            </div>
          </div>
        </div>
      </div>
      <div class="part batch-agent" aria-hidden="true" data-node="agent">
        <strong>{{ words.life.agent }}</strong>
      </div>
      <JournalStrip :facts="facts" data-node="journal" />
    </div>
  </Steps>
</template>
