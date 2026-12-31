<script setup lang="ts">
import type { State } from "../diagrams/journal.ts";
import Mark from "./Mark.vue";

defineProps<{ state: State | "off" | "fail"; word: string }>();
const MARKS = { pending: "wait", ready: "wait", assigned: "wait", retryWait: "wait", running: "run", succeeded: "done", off: "off", fail: "fail" } as const;
</script>

<template>
  <span class="badge" :class="[`tone-${MARKS[state]}`, { quiet: state === 'pending' }]"><Mark :key="state" :mark="MARKS[state]" />{{ word }}</span>
</template>
