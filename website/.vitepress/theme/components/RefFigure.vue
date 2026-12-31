<script setup lang="ts">
import { useWords } from "../words";
import Mark from "./Mark.vue";

const words = useWords();
</script>

<template>
  <div class="ref-figure" role="img" :aria-label="words.reference.alt">
    <div class="ref-store">
      <small>{{ words.reference.storage }}</small>
      <div class="ref-table"><i v-for="n in 20" :key="n" /></div>
      <span>{{ words.reference.writer }}</span>
    </div>
    <svg class="ref-link" viewBox="0 0 56 24" aria-hidden="true"><path d="M54 12H5M10 6.5L4 12l6 5.5" /></svg>
    <div class="ref-fact on-shell">
      <small>{{ words.reference.fact }}</small>
      <span class="cell"
        ><span class="kind"><Mark mark="done" />TaskSucceeded</span><span class="of">extract_orders #1</span>
        <span class="ref-fields"><b v-for="field in words.reference.fields" :key="field">{{ field }}</b></span></span
      >
    </div>
  </div>
</template>
