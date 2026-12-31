<script setup lang="ts">
import { withBase } from "vitepress";
import { computed, onMounted, ref } from "vue";
import { words } from "../diagrams/strings.ts";

// One 404.html serves every address, so the language is read from the address, once there is one.
const russian = ref(false);
onMounted(() => {
  russian.value = location.pathname.startsWith(withBase("/ru/"));
});
const lost = computed(() => (russian.value ? words.ru : words.en).lost);
</script>

<template>
  <main class="lost">
    <div class="lost-tape on-shell" aria-hidden="true">
      <span class="cell" /><span class="cell" /><span class="cell gap">404</span><span class="cell" /><span class="cell" />
    </div>
    <h1>{{ lost.title }}</h1>
    <p>{{ lost.text }}</p>
    <a class="cta" :href="withBase(russian ? '/ru/' : '/')">{{ lost.home }}</a>
  </main>
</template>
