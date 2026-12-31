<script setup lang="ts">
import { computed, ref } from "vue";
import Mark from "../components/Mark.vue";
import { marked, useWords } from "../words";
import Wires from "./Wires.vue";

const words = useWords();
const pieces = computed(() => words.value.pieces);

const wires = computed(() => {
  const { browser, cli, stream, facts, publish, read, values } = pieces.value.wires;
  return [
    { id: "console", from: "console", to: "standbyA", label: browser },
    { id: "cli", from: "cli", to: "leader", label: cli },
    { id: "agent", from: "agent", to: "leader", label: stream },
    { id: "facts", from: "servers", to: "journal", label: facts },
    { id: "publish", from: "cli", to: "storage", label: publish },
    { id: "read", from: "servers", to: "storage", label: read },
    { id: "values", from: "agent", to: "storage", label: values },
  ];
});
const LINKS: Record<string, string[]> = {
  console: ["console"],
  cli: ["cli", "publish"],
  leader: ["cli", "agent", "facts", "read"],
  standby: ["console", "facts", "read"],
  journal: ["facts"],
  agent: ["agent", "values"],
  storage: ["publish", "read", "values"],
};
const PARTS = ["journal", "console", "standbyB", "standbyA", "leader", "cli", "agent", "storage"] as const;
const captionOf = (part: string) => (part.startsWith("standby") ? "standby" : part);

const chosen = ref("");
const over = ref("");
const now = computed(() => over.value || chosen.value);
const lit = computed(() => LINKS[now.value] ?? []);
const all = computed(() => [["", pieces.value.hint] as const, ...Object.entries(pieces.value.captions)]);
</script>

<template>
  <figure class="diagram" role="group" :aria-label="pieces.label">
    <div class="stage pieces-stage" :class="{ 'has-choice': now }">
      <Wires :wires="wires" :lit="lit" />
      <div class="servers" data-node="servers" />
      <button
        v-for="part in PARTS"
        :key="part"
        type="button"
        class="part piece"
        :class="[`piece-${part}`, { 'is-now': captionOf(part) === now, 'on-shell': part === 'journal' }]"
        :data-node="part"
        :aria-pressed="captionOf(part) === chosen"
        :aria-describedby="`about-${captionOf(part)}`"
        @mouseenter="over = captionOf(part)"
        @mouseleave="over = ''"
        @focus="over = captionOf(part)"
        @blur="over = ''"
        @click="chosen = captionOf(part)"
      >
        <strong>{{ pieces.names[part][0] }}</strong>
        <small :class="{ 'is-leading': part === 'leader' }">{{ pieces.names[part][1] }}</small>
        <span v-if="part === 'agent'" class="host" aria-hidden="true">
          <small>{{ pieces.host }}</small>
          <span class="processes">
            <span v-for="n in 3" :key="n" class="process is-running"><Mark mark="run" />{{ pieces.process }}</span>
          </span>
        </span>
        <span v-if="part === 'journal'" class="mini-tape" aria-hidden="true"><i v-for="n in 16" :key="n" /></span>
      </button>
    </div>
    <figcaption class="told">
      <ul class="captions">
        <li v-for="[part, caption] in all" :id="`about-${part || 'parts'}`" :key="part" :class="{ 'is-now': part === now, hint: !part }">
          <strong>{{ caption.title }}</strong>
          <span v-html="marked(caption.text)" />
        </li>
      </ul>
    </figcaption>
  </figure>
</template>
