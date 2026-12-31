<script setup lang="ts">
// The words are the console's: `remarkText` in `ui/src/api/remark.ts`.
import { words as all } from "../diagrams/strings.ts";
import { useWords } from "../words";
import StateBadge from "./StateBadge.vue";

const words = useWords();
</script>

<template>
  <div class="why-figure" role="img" :aria-label="words.why.alt">
    <div v-for="[task, state, reason] in words.why.rows" :key="task" class="why-row" lang="en">
      <strong>{{ task }}</strong>
      <StateBadge :state="state" :word="all.en.states[state]" />
      <span>{{ reason }}</span>
    </div>
  </div>
</template>
