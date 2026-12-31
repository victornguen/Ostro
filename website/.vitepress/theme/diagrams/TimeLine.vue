<script setup lang="ts">
// The one look for everything drawn over time. Where things stand is here, to scale; what they are called is in the
// strings, in the same order.
import { computed } from "vue";
import { marked, useWords } from "../words";

type Look = "leads" | "nobody" | "run" | "off" | "free" | "term" | "made" | "none";
type Span = [from: number, to: number, look: Look];
type Line = {
  lanes: { spans: Span[]; renewed?: number[]; asked?: [from: number, to: number] }[];
  // `low` puts the words in a second row. They start at the moment, end there, or stand about it.
  moments: { at: number; low?: true; words?: "start" | "end" }[];
};
type Drawing = { length: number; lines: Line[] };

const props = defineProps<{ of: "lease" | "slot" | "leader" | "pause" }>();

// Minutes. A lease of 5, renewed every quarter; an unanswered renewal is sent again every 3 s (decision record 0009).
const lease: Drawing = {
  length: 10,
  lines: [
    {
      lanes: [
        { spans: [[0, 2.7, "leads"], [2.7, 5.2, "nobody"], [5.2, 10, "leads"]] },
        { spans: [[0, 10, "run"]], renewed: [1.25, 2.5, 5.25, 6.5, 7.75, 9], asked: [3.75, 5.25] },
        { spans: [[2.5, 7.5, "term"]] },
      ],
      moments: [{ at: 2.5, words: "end" }, { at: 3.75, low: true }, { at: 5.25 }, { at: 7.5, words: "start" }],
    },
    {
      lanes: [
        { spans: [[0, 2.7, "leads"], [2.7, 10, "nobody"]] },
        { spans: [[0, 7.5, "run"]], renewed: [1.25, 2.5], asked: [3.75, 7.5] },
        { spans: [[2.5, 7.5, "term"]] },
      ],
      moments: [{ at: 2.5, words: "end" }, { at: 3.75, low: true }, { at: 7.5, words: "start" }],
    },
  ],
};
// Minutes, the last renewal at 0.2: lease 5, margin 1.
const slot: Drawing = {
  length: 7.6,
  lines: [
    {
      lanes: [{ spans: [[0, 1, "run"], [1, 7.6, "off"]], renewed: [0.2] }, { spans: [[0, 6.2, "run"], [6.2, 7.6, "free"]] }],
      moments: [{ at: 0.2, low: true, words: "start" }, { at: 1, words: "start" }, { at: 5.2, words: "end" }, { at: 6.2, low: true, words: "end" }],
    },
    {
      lanes: [{ spans: [[0, 1, "run"], [1, 7.6, "off"]], renewed: [0.2] }, { spans: [[0, 2.7, "run"], [2.7, 7.6, "free"]] }],
      moments: [{ at: 0.2, low: true, words: "start" }, { at: 1, words: "start" }, { at: 2.7, words: "start" }],
    },
  ],
};
// Hours: a due time in the first part of each.
const due = (count: number) => Array.from({ length: count }, (_, hour) => ({ at: hour + 0.14, words: "start" as const }));
const runs = (count: number, missed: number[] = []): Span[] =>
  Array.from({ length: count }, (_, hour) => [hour + 0.14, hour + 0.9, missed.includes(hour) ? "none" : "made"]);
const leader: Drawing = {
  length: 4,
  lines: [{ lanes: [{ spans: [[0, 1.9, "leads"], [1.9, 4, "leads"]] }, { spans: runs(4) }], moments: due(4) }],
};
const pause: Drawing = {
  length: 6,
  lines: [{ lanes: [{ spans: [[0, 1.7, "leads"], [1.7, 3.7, "off"], [3.7, 6, "leads"]] }, { spans: runs(6, [2, 3]) }], moments: due(6) }],
};
const DRAWINGS = { lease, slot, leader, pause };

const words = useWords();
const drawing = computed(() => DRAWINGS[props.of]);
const said = computed(() => words.value.lines[props.of]);
const at = (moment: number) => `${(moment / drawing.value.length) * 100}%`;
const part = (from: number, to: number) => ({ left: at(from), width: at(to - from) });
</script>

<template>
  <figure class="diagram">
    <div class="stage lines" :class="`is-${of}`" role="img" :aria-label="said.alt">
      <section v-for="(line, index) in drawing.lines" :key="index" class="time-line">
        <strong v-if="said.titles[index]">{{ said.titles[index] }}</strong>
        <div v-for="(lane, row) in line.lanes" :key="row" class="lane">
          <small>{{ said.lanes[row] }}</small>
          <div class="lane-way">
            <span v-for="([from, to, look], place) in lane.spans" :key="place" class="span" :class="`is-${look}`" :style="part(from, to)">{{
              said.spans[index][row][place]
            }}</span>
            <i v-if="lane.asked" class="asked" :style="part(...lane.asked)" />
            <i v-for="time in lane.renewed" :key="time" class="renewed" :style="{ left: at(time) }" />
          </div>
        </div>
        <div class="moments">
          <div
            v-for="(moment, place) in line.moments"
            :key="place"
            class="moment"
            :class="{ 'is-low': moment.low }"
            :style="{ left: at(moment.at), '--at': moment.words === 'start' ? '0%' : moment.words === 'end' ? '-100%' : at(-moment.at) }"
          >
            <span v-html="marked(said.moments[index][place])" />
          </div>
        </div>
      </section>
    </div>
    <figcaption class="told note" v-html="marked(said.note)" />
  </figure>
</template>
