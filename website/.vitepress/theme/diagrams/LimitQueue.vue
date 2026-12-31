<script setup lang="ts">
// One pass over the ready tasks: `State::judge` in `crates/core/src/state/wait.rs`. The reasons are the console's words.
import StateBadge from "../components/StateBadge.vue";
import { marked, useWords } from "../words";

const words = useWords();
const HELD = 3;
const CAPACITY = 4;
const TASKS = [
  { task: "big_query", needs: 3, state: "ready" },
  { task: "small_query", needs: 1, state: "ready" },
  { task: "send_mail", needs: 0, state: "assigned" },
] as const;
</script>

<template>
  <figure class="diagram">
    <div class="stage limit-stage" role="img" :aria-label="words.limits.alt">
      <div class="limit-row is-limit">
        <span class="limit-name"
          ><strong>{{ words.limits.limit }} <code>warehouse</code></strong
          ><small>{{ words.limits.held }}</small></span
        >
        <span class="units">
          <i v-for="n in CAPACITY" :key="n" :class="n <= HELD ? 'is-held' : 'is-free'" />
        </span>
      </div>
      <p class="limit-queue">{{ words.limits.queue }}</p>
      <div v-for="({ task, needs, state }, index) in TASKS" :key="task" class="limit-row" :class="{ 'is-out': state === 'assigned' }">
        <span class="limit-name"
          ><strong
            ><code>{{ task }}</code></strong
          ><small>{{ words.limits.needs[index] }}</small></span
        >
        <span class="units">
          <i v-for="n in needs" :key="n" :style="{ gridColumn: HELD + n }" :class="HELD + n > CAPACITY ? 'is-over' : needs === 1 ? 'is-kept' : 'is-asked'" />
        </span>
        <StateBadge :state="state" :word="words.states[state]" />
        <span class="limit-why" v-html="marked(words.limits.reasons[index])" />
      </div>
    </div>
    <figcaption class="told note" v-html="marked(words.limits.note)" />
  </figure>
</template>
