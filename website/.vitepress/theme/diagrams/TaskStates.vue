<script setup lang="ts">
// The states of a task, and the fact that leads into each: `crates/core/src/state/fold.rs`.
import { computed, ref } from "vue";
import Mark from "../components/Mark.vue";
import MoveFacts from "../components/MoveFacts.vue";
import { marked, useWords } from "../words";
import type { Kind } from "./journal.ts";
import Wires from "./Wires.vue";

type Node = { id: string; names?: string[]; mark: "wait" | "run" | "done" | "fail" | "off"; facts: Kind[]; from: string[] };
const NODES: Node[] = [
  { id: "pending", mark: "wait", facts: ["RunStarted"], from: [] },
  { id: "ready", mark: "wait", facts: ["TaskReady", "AssignmentAbandoned"], from: ["pending", "retry_wait", "assigned"] },
  { id: "assigned", mark: "wait", facts: ["TaskAssigned"], from: ["ready"] },
  { id: "running", mark: "run", facts: ["TaskRunning"], from: ["assigned"] },
  { id: "succeeded", mark: "done", facts: ["TaskSucceeded"], from: ["running", "retry_wait", "ready"] },
  { id: "retry_wait", mark: "wait", facts: ["TaskFailed", "AttemptSuspected"], from: ["running"] },
  { id: "failed", mark: "fail", facts: ["TaskFailed", "AttemptSuspected"], from: ["running"] },
  { id: "skipped", names: ["upstream_failed", "not_taken"], mark: "off", facts: ["TaskSkipped"], from: ["pending"] },
  { id: "cancelling", mark: "off", facts: ["TaskCancelling"], from: ["assigned", "running"] },
  { id: "cancelled", mark: "off", facts: ["TaskCancelled"], from: ["cancelling", "pending", "ready", "retry_wait"] },
];
// Told and not drawn: any state that is not final can be cancelled, and a suspected attempt can still succeed.
const UNDRAWN = ["pending-cancelled", "ready-cancelled", "retry_wait-cancelled", "assigned-cancelling", "running-cancelling", "retry_wait-succeeded", "ready-succeeded"];
const lines = NODES.flatMap(({ id, from }) => from.map((source) => ({ id: `${source}-${id}`, from: source, to: id, arrow: true }))).filter(
  (line) => !UNDRAWN.includes(line.id),
);

const words = useWords();
const chosen = ref("");
const over = ref("");
const now = computed(() => NODES.find(({ id }) => id === (over.value || chosen.value)));
const lit = computed(() => (now.value ? now.value.from.map((source) => `${source}-${now.value!.id}`) : []));
// The two ways between these lie on one another, and the lit one has to show.
const cut = computed(() => (now.value?.id === "ready" ? ["ready-assigned"] : []));
</script>

<template>
  <figure class="diagram" role="group" :aria-label="words.taskStates.label">
    <div class="stage states-stage" :class="{ 'has-choice': now }">
      <Wires :wires="lines" :lit="lit" :cut="cut" />
      <small class="states-cancel">{{ words.taskStates.cancel }}</small>
      <button
        v-for="node in NODES"
        :key="node.id"
        type="button"
        class="state"
        :class="[`tone-${node.mark}`, { 'is-now': node === now, 'is-from': now?.from.includes(node.id) }]"
        :style="{ gridArea: node.id }"
        :data-node="node.id"
        :aria-pressed="chosen === node.id"
        :aria-describedby="`state-${node.id}`"
        @mouseenter="over = node.id"
        @mouseleave="over = ''"
        @focus="over = node.id"
        @blur="over = ''"
        @click="chosen = node.id"
      >
        <span v-for="name in node.names ?? [node.id]" :key="name"><Mark :mark="node.mark" />{{ name }}</span>
      </button>
    </div>
    <figcaption class="told states-told">
      <ul class="captions">
        <li class="hint" :class="{ 'is-now': !now }">
          <strong>{{ words.taskStates.hint.title }}</strong>
          <span v-html="marked(words.taskStates.hint.text)" />
        </li>
        <li v-for="node in NODES" :id="`state-${node.id}`" :key="node.id" :class="{ 'is-now': node === now }">
          <strong
            >{{ (node.names ?? [node.id]).join(", ") }}<small v-if="node.from.length"> {{ words.taskStates.from }} {{ node.from.join(", ") }}</small></strong
          >
          <MoveFacts :kinds="node.facts" />
          <span v-html="marked(words.taskStates.told[node.id])" />
        </li>
      </ul>
    </figcaption>
  </figure>
</template>
