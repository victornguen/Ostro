// Plays a story of steps. A step is a list of beats: messages travel, then facts land, then what follows from them shows.
import { computed, onBeforeUnmount, onMounted, ref, watch, type Ref } from "vue";
import { useMotion } from "../motion";
import { type Fact, type Said, written } from "./journal.ts";
import type { Message } from "./Wires.vue";

export type Beat<Scene> = { send?: Message[]; facts?: Said[]; scene?: Partial<Scene> };
type Sender = { send(message: Message): Promise<void>; clear(): void };

const wait = (ms: number) => new Promise((done) => setTimeout(done, ms));

export function usePlayer<Scene extends object>(options: {
  steps: () => Beat<Scene>[][];
  scene: Scene;
  before?: Fact[];
  wires: Ref<Sender | undefined>;
  stage: Ref<HTMLElement | undefined>;
  // How long a step's caption takes to read.
  length: (step: number) => number;
}) {
  const { reduced } = useMotion();
  const beats = computed(() => options.steps().flat());
  const count = options.steps().length;
  const until = (step: number) => options.steps().slice(0, step + 1).flat().length;

  // The server renders the end of the story, which is what a reader without scripts sees.
  const step = ref(count - 1);
  const landed = ref(beats.value.length); // beats whose facts are on the tape
  const shown = ref(beats.value.length); // beats whose consequences show
  const playing = ref(false);
  let turn = 0;
  let seen = false;

  const facts = computed(() => {
    const before = options.before ?? [];
    return [...before, ...written(beats.value.slice(0, landed.value).flatMap(({ facts }) => (facts ? [facts] : [])), before)];
  });
  const folded = computed(() => {
    const said = beats.value.slice(0, shown.value).reduce((sum, { facts }) => sum + (facts?.length ?? 0), options.before?.length ?? 0);
    return facts.value.slice(0, said);
  });
  const scene = computed<Scene>(() => Object.assign({}, options.scene, ...beats.value.slice(0, shown.value).map((beat) => beat.scene)));

  function settle(at: number) {
    turn++;
    options.wires.value?.clear();
    step.value = at;
    landed.value = shown.value = until(at);
  }

  // False if something else took over meanwhile.
  async function perform(at: number): Promise<boolean> {
    settle(at);
    if (reduced.value) return true;
    const mine = turn;
    let index = at === 0 ? 0 : until(at - 1);
    landed.value = shown.value = index;
    await wait(240);
    for (const beat of options.steps()[at]) {
      if (turn !== mine) return false;
      if (beat.send) await Promise.all(beat.send.map((message) => options.wires.value?.send(message)));
      if (turn !== mine) return false;
      index++;
      landed.value = index;
      if (beat.facts) await wait(420 + 90 * beat.facts.length);
      if (turn !== mine) return false;
      shown.value = index;
      await wait(beat.scene ? 520 : 260);
    }
    return turn === mine;
  }

  async function play(from = step.value >= count - 1 ? 0 : step.value + 1) {
    playing.value = true;
    for (let at = from; at < count; at++) {
      if (!(await perform(at))) return;
      const mine = turn;
      if (at < count - 1) await wait(Math.min(7500, Math.max(2200, options.length(at) * 32)));
      if (turn !== mine || !playing.value) return;
    }
    playing.value = false;
  }
  function pause() {
    playing.value = false;
    settle(step.value);
  }
  function go(to: number) {
    playing.value = false;
    if (to < 0 || to >= count) return;
    if (to === step.value + 1) void perform(to);
    else settle(to);
  }

  onMounted(() => {
    if (reduced.value || document.documentElement.dataset.motion === "reduced") settle(0);
    else {
      step.value = 0;
      landed.value = shown.value = 0;
    }
    const stage = options.stage.value;
    if (!stage) return;
    // Plays once when it is first in view, and stops when it is left.
    const sight = new IntersectionObserver(
      ([entry]) => {
        if (entry.intersectionRatio >= 0.6 && !seen) {
          seen = true;
          if (!reduced.value) void play(0);
        } else if (!entry.isIntersecting && playing.value) pause();
      },
      { threshold: [0, 0.6] },
    );
    sight.observe(stage);
    const hidden = () => document.hidden && playing.value && pause();
    document.addEventListener("visibilitychange", hidden);
    onBeforeUnmount(() => {
      turn++;
      sight.disconnect();
      document.removeEventListener("visibilitychange", hidden);
    });
  });
  watch(reduced, () => playing.value && pause());

  return { step, count, playing, facts, folded, scene, play, pause, go };
}
