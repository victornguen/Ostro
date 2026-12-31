<script setup lang="ts">
// The journal as a tape. Facts that were committed together are one piece of it. It only ever grows to the right.
import { computed, nextTick, onMounted, ref, watch } from "vue";
import Mark from "../components/Mark.vue";
import { useMotion } from "../motion";
import { useWords } from "../words";
import { type Fact, MARKS } from "./journal.ts";

const props = defineProps<{ facts: Fact[]; still?: boolean }>();
const words = useWords();
const { reduced } = useMotion();
const view = ref<HTMLElement>();
const tape = ref<HTMLElement>();

const batches = computed(() => {
  const found: Fact[][] = [];
  for (const fact of props.facts) {
    if (found.at(-1)?.[0].batch === fact.batch) found.at(-1)?.push(fact);
    else found.push([fact]);
  }
  return found;
});

const cell = (seq?: number) => tape.value?.querySelector<HTMLElement>(`[data-seq="${seq}"]`);
const toEnd = () => view.value && (view.value.scrollLeft = view.value.scrollWidth);

onMounted(toEnd);
watch(
  () => props.facts,
  async (now, before) => {
    const last = before.at(-1)?.seq ?? 0;
    const was = cell(last)?.getBoundingClientRect().left;
    await nextTick();
    toEnd();
    const added = now.filter(({ seq }) => seq > last);
    if (reduced.value || added.length === 0 || now.length <= before.length - added.length) return;
    // The tape moves on by what was added to it, then the new facts land.
    const is = cell(last)?.getBoundingClientRect().left;
    const moved = was !== undefined && is !== undefined ? was - is : 0;
    if (Math.abs(moved) > 1)
      tape.value?.animate([{ transform: `translateX(${moved}px)` }, { transform: "none" }], {
        duration: 460,
        easing: "cubic-bezier(0.77, 0, 0.175, 1)",
      });
    added.forEach(({ seq }, index) => {
      cell(seq)?.animate([{ opacity: 0, transform: "translateY(-16px) scale(0.97)" }, { opacity: 1, transform: "none" }], {
        duration: 380,
        delay: (Math.abs(moved) > 1 ? 140 : 0) + index * 90,
        easing: "cubic-bezier(0.23, 1, 0.32, 1)",
        fill: "backwards",
      });
    });
  },
);
</script>

<template>
  <div class="journal on-shell">
    <div class="journal-head">
      <svg viewBox="0 0 18 14" aria-hidden="true"><path d="M1.5 2.5h15v9h-15zM6.5 2.5v9M11.5 2.5v9" /></svg>
      {{ words.journal }}
    </div>
    <div ref="view" class="journal-view" :tabindex="still ? undefined : 0" :role="still ? undefined : 'region'" :aria-label="still ? undefined : words.journal">
      <p v-if="facts.length === 0" class="journal-empty">{{ words.journalEmpty }}</p>
      <ol v-else ref="tape" class="tape">
        <li v-for="batch in batches" :key="batch[0].batch" class="batch">
          <span v-for="fact in batch" :key="fact.seq" class="cell" :data-seq="fact.seq">
            <span class="kind"><Mark :mark="MARKS[fact.kind] ?? 'note'" />{{ fact.kind }}</span>
            <span class="of"><span class="seq">{{ fact.seq }}</span>{{ fact.task }}<template v-if="fact.attempt"> #{{ fact.attempt }}</template></span>
          </span>
        </li>
      </ol>
    </div>
  </div>
</template>
