<script setup lang="ts">
// docs/evidence/raw/gate-leader-kills.txt: milliseconds from the kill of the leading server to the next lease.
import { useData } from "vitepress";
import { computed } from "vue";
import { useWords } from "../words";

const MS = [
  5066, 4974, 5080, 5035, 5081, 5070, 4971, 5011, 5080, 5025, 5086, 5031, 5005, 5068, 4993, 5034, 5066, 5016, 5006, 5040,
  5090, 5006, 4991, 5052, 5001, 5052, 5092, 5006, 5023, 5037, 5005, 5055, 5061, 5017, 4991, 5058, 5026, 5003, 5063, 5091,
  4972, 5057, 5099, 4949, 5041, 4997, 5008, 5011, 5083, 5016, 5006, 5008, 5010, 5098, 5044, 4996, 5009, 5011, 5105, 5015,
  5047, 5014, 5021, 5007, 5080, 5021, 5023, 5020, 5028, 4978, 4997, 5036, 4998, 5033, 5009, 5081, 5041, 5043, 4994, 5017,
  5024, 5019, 5025, 5030, 5040, 5026, 5048, 5032, 5010, 5008, 5026, 5006, 5034, 5031, 5059, 5027, 5004, 4959, 5038, 5037,
];
const [LOW, HIGH, STEP] = [4930, 5120, 5]; // ms: the axis, and the width of one column of dots
const PLOT = { left: 12, right: 588, floor: 176, dot: 13 };
const x = (ms: number) => PLOT.left + ((ms - LOW) / (HIGH - LOW)) * (PLOT.right - PLOT.left);

const heights = new Map<number, number>();
const dots = [...MS]
  .sort((a, b) => a - b)
  .map((ms) => {
    const column = Math.floor(ms / STEP) * STEP + STEP / 2;
    const under = heights.get(column) ?? 0;
    heights.set(column, under + 1);
    return { cx: x(column), cy: PLOT.floor - 9 - under * PLOT.dot };
  });

const { lang } = useData();
const words = useWords();
const ticks = computed(() =>
  [4950, 5000, 5050, 5100].map((ms) => ({
    x: x(ms),
    text: `${(ms / 1000).toLocaleString(lang.value, { minimumFractionDigits: 2 })} ${words.value.kills.seconds}`,
  })),
);
</script>

<template>
  <figure class="sheet kills">
    <figcaption>{{ words.kills.title }}</figcaption>
    <svg viewBox="0 0 600 204" role="img" :aria-label="words.kills.alt">
      <path class="floor" :d="`M0 ${PLOT.floor}H600`" />
      <path class="lease-end" :d="`M${x(5000)} 18V${PLOT.floor}`" />
      <text class="lease-word" :x="x(5000) - 8" y="28" text-anchor="end">{{ words.kills.lease }}</text>
      <circle v-for="(dot, index) in dots" :key="index" v-bind="dot" r="5.25" />
      <text v-for="tick in ticks" :key="tick.x" :x="tick.x" y="197" text-anchor="middle">{{ tick.text }}</text>
    </svg>
  </figure>
</template>
