<script setup lang="ts">
// The facts that a move writes to the journal, or that it writes none.
import { type Kind, MARKS } from "../diagrams/journal.ts";
import { useWords } from "../words";
import Mark from "./Mark.vue";

defineProps<{ kinds?: Kind[] }>();
const words = useWords();
</script>

<template>
  <div class="move-facts on-shell" :class="{ 'is-empty': !kinds }">
    <template v-if="kinds"><span v-for="kind in kinds" :key="kind" class="cell"><span class="kind"><Mark :mark="MARKS[kind] ?? 'note'" />{{ kind }}</span></span></template>
    <span v-else>{{ words.moves.reads }}</span>
  </div>
</template>
