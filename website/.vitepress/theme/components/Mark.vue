<script setup lang="ts">
// The console's marks for a state: one shape for each, one stroke.
defineProps<{ mark: "wait" | "run" | "done" | "fail" | "off" | "note" }>();
</script>

<template>
  <svg class="mark" :class="`is-${mark}`" viewBox="0 0 14 14" aria-hidden="true">
    <template v-if="mark === 'run'">
      <circle cx="7" cy="7" r="5.75" opacity="0.3" />
      <path class="turning" d="M7 1.25a5.75 5.75 0 0 1 5.75 5.75" />
    </template>
    <circle v-else-if="mark === 'note'" cx="7" cy="7" r="2" />
    <template v-else>
      <circle cx="7" cy="7" r="5.75" />
      <path v-if="mark === 'wait'" d="M7 3.9V7l2.1 1.3" />
      <path v-if="mark === 'done'" d="M4.6 7.2l1.7 1.7 3.2-3.6" />
      <path v-if="mark === 'fail'" d="M5.1 5.1l3.8 3.8M8.9 5.1L5.1 8.9" />
      <path v-if="mark === 'off'" d="M2.95 11.05l8.1-8.1" />
    </template>
  </svg>
</template>
