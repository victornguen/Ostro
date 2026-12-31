<script setup lang="ts">
// The frame of a story: its picture, one caption at a time, and the controls. All captions are always in the page, one
// over the other, so its height never changes; without scripts they are a plain list.
import { useWords, marked } from "../words";
import type { Caption } from "./strings.ts";

defineProps<{ label: string; captions: Caption[]; step: number; playing: boolean }>();
defineEmits<{ go: [step: number]; play: []; pause: [] }>();
const words = useWords();
</script>

<template>
  <figure class="diagram" role="group" :aria-label="label">
    <slot />
    <figcaption class="told">
      <ol class="captions">
        <li v-for="(caption, index) in captions" :key="index" :class="{ 'is-now': index === step }">
          <strong>{{ caption.title }}</strong>
          <span v-html="marked(caption.text)" />
        </li>
      </ol>
      <p class="sr-only" aria-live="polite">
        <template v-if="step >= 0">{{ words.steps.step }} {{ step + 1 }}. {{ captions[step].title }}. {{ captions[step].text.replaceAll("`", "") }}</template>
      </p>
      <div class="controls">
        <button type="button" class="control is-main" @click="playing ? $emit('pause') : $emit('play')">
          <svg viewBox="0 0 16 16" aria-hidden="true">
            <path v-if="playing" d="M5.5 3.5v9M10.5 3.5v9" />
            <path v-else class="solid" d="M5 3.2v9.6l7.6-4.8z" />
          </svg>
          {{ playing ? words.steps.pause : step === captions.length - 1 ? words.steps.again : words.steps.play }}
        </button>
        <button type="button" class="control" :disabled="step === 0" :aria-label="words.steps.previous" @click="$emit('go', step - 1)">
          <svg viewBox="0 0 16 16" aria-hidden="true"><path d="M10 3.5L5.5 8l4.5 4.5" /></svg>
        </button>
        <button type="button" class="control" :disabled="step === captions.length - 1" :aria-label="words.steps.next" @click="$emit('go', step + 1)">
          <svg viewBox="0 0 16 16" aria-hidden="true"><path d="M6 3.5L10.5 8 6 12.5" /></svg>
        </button>
        <div class="ticks">
          <button
            v-for="(caption, index) in captions"
            :key="index"
            type="button"
            class="tick"
            :class="{ 'is-past': index <= step }"
            :aria-label="`${words.steps.step} ${index + 1}: ${caption.title}`"
            :aria-current="index === step ? 'step' : undefined"
            @click="$emit('go', index)"
          />
        </div>
        <span class="counter">{{ step + 1 }} / {{ captions.length }}</span>
      </div>
    </figcaption>
  </figure>
</template>
