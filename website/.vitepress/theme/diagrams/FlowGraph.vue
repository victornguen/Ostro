<script setup lang="ts">
// The graph of `revenue`, the flow on the page. A label is the parameter that takes the value.
import { computed } from "vue";
import { marked, useWords } from "../words";
import Wires from "./Wires.vue";

const words = useWords();
const TASKS = ["extract", "total", "publish", "clean_up"];
const PARAMS = [
  ["day", "date"],
  ["rate", "Decimal"],
];
const wires = computed(() => [
  { id: "day", from: "day", to: "extract", arrow: true },
  { id: "rate", from: "rate", to: "total", arrow: true },
  { id: "orders", from: "extract", to: "total", arrow: true, label: "orders" },
  { id: "amount", from: "total", to: "publish", arrow: true, label: "amount" },
  { id: "after", from: "publish", to: "clean_up", arrow: true, dashed: true, label: words.value.graph.order },
]);
</script>

<template>
  <figure class="diagram">
    <div class="stage graph-stage" role="img" :aria-label="words.graph.alt">
      <Wires :wires="wires" />
      <div v-for="[name, type] in PARAMS" :key="name" class="graph-param" :style="{ gridArea: name }" :data-node="name">
        <small>{{ words.graph.param }}</small>
        <code>{{ name }}: {{ type }}</code>
      </div>
      <div v-for="task in TASKS" :key="task" class="part" :style="{ gridArea: task }" :data-node="task">
        <code>{{ task }}</code>
      </div>
    </div>
    <figcaption class="told note">
      <span v-html="marked(words.graph.note)" />
      <!-- Scripts draw the lines. -->
      <span class="without-scripts" aria-hidden="true">{{ words.graph.alt }}</span>
    </figcaption>
  </figure>
</template>
