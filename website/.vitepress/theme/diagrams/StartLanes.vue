<script setup lang="ts">
// Decision record 0009: three steps to a start. Time runs down, and each event is one row between the lanes.
import { computed, ref } from "vue";
import Mark from "../components/Mark.vue";
import StateBadge from "../components/StateBadge.vue";
import { useWords } from "../words";
import { fold, type Kind, MARKS, nothing } from "./journal.ts";
import { type Beat, usePlayer } from "./player.ts";
import Steps from "./Steps.vue";

type Event = { fact?: Kind; to?: "agent" | "leader"; text?: string; process?: "ready" | "running"; note?: true };
const TASK = "extract";

const words = useWords();
const stage = ref<HTMLElement>();
const none = ref();

const bands: Event[][] = [
  [{ fact: "TaskAssigned" }, { to: "agent", text: "Assign" }, { process: "ready" }, { to: "leader", text: "Accepted" }],
  [{ fact: "TaskRunning" }, { to: "agent", text: "Start" }],
  [{ note: true }, { process: "running" }],
];
const numbered = bands.map((events, band) => {
  const before = bands.slice(0, band).flat().length;
  return events.map((event, index) => ({ ...event, row: before + index + 1 }));
});
const steps = (): Beat<{ rows: number }>[][] =>
  numbered.map((events) =>
    events.map(({ fact, row }) => ({
      facts: fact && [{ kind: fact, task: TASK, attempt: fact === "TaskAssigned" ? 1 : undefined }],
      scene: { rows: row },
    })),
  );

const { step, playing, folded, scene, play, pause, go } = usePlayer({
  steps,
  scene: { rows: 0 },
  before: [{ kind: "TaskReady", task: TASK, seq: 40, batch: 1 }],
  wires: none,
  stage,
  length: (at) => words.value.start.captions[at].text.length,
});
const task = computed(() => fold(folded.value).tasks[TASK] ?? nothing());
</script>

<template>
  <Steps :label="words.start.label" :captions="words.start.captions" :step="step" :playing="playing" @go="go" @play="play()" @pause="pause">
    <div ref="stage" class="stage lanes" aria-hidden="true">
      <div class="lanes-head">
        <strong>{{ words.journal }}</strong>
        <strong>{{ words.life.leader }}</strong>
        <strong>{{ words.life.agent }}</strong>
        <StateBadge :state="task.state" :word="words.states[task.state]" />
      </div>
      <div v-for="(events, band) in numbered" :key="band" class="band" :class="{ 'is-now': band === step }">
        <b>{{ band + 1 }}</b>
        <div v-for="event in events" :key="event.row" class="event" :class="{ 'is-shown': event.row <= scene.rows }">
          <span v-if="event.fact" class="cell on-shell"
            ><span class="kind"><Mark :mark="MARKS[event.fact] ?? 'note'" />{{ event.fact }}</span></span
          >
          <span v-if="event.fact || event.to" class="shot" :class="event.fact ? 'to-journal' : `to-${event.to}`">
            <span v-if="event.text">{{ event.text }}</span>
          </span>
          <span v-if="event.process" class="process" :class="`is-${event.process}`">{{ words.start[event.process] }}</span>
          <span v-if="event.note" class="process is-none">{{ words.start.record }}</span>
        </div>
      </div>
    </div>
  </Steps>
</template>
