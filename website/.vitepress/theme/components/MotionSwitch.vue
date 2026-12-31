<script setup lang="ts">
import { useMotion } from "../motion";
import { useWords } from "../words";

const words = useWords();
const { reduced, choose } = useMotion();
</script>

<template>
  <button
    type="button"
    class="motion-switch"
    role="switch"
    :aria-checked="!reduced"
    :aria-label="words.motion.label"
    :title="`${words.motion.label}: ${reduced ? words.motion.reduced : words.motion.full}`"
    @click="choose(!reduced)"
  >
    <svg viewBox="0 0 18 18" aria-hidden="true">
      <circle cx="12" cy="9" r="4.25" />
      <path v-if="reduced" d="M3.5 3.5l11 11" />
      <path v-else d="M5.5 5.5h-3M4.5 9h-3M5.5 12.5h-3" />
    </svg>
    <span class="said">{{ words.motion.label }}: {{ reduced ? words.motion.reduced : words.motion.full }}</span>
  </button>
</template>
