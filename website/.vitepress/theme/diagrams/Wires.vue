<script setup lang="ts">
// The lines between the parts of a diagram, laid by where the parts stand, so that one drawing serves every width and
// both languages. A part is an element with `data-node`. Messages travel along the lines.
import { nextTick, onBeforeUnmount, onMounted, ref, shallowRef } from "vue";

export type Wire = { id: string; from: string; to: string; around?: boolean; arrow?: boolean; label?: string; dashed?: boolean };
export type Message = { wire: string; label: string; back?: boolean; refused?: boolean };
type Point = [number, number];

const props = defineProps<{ wires: Wire[]; lit?: string[]; cut?: string[] }>();
const svg = ref<SVGSVGElement>();
const layer = ref<HTMLElement>();
const lines = shallowRef<{ id: string; d: string; tip: string; label?: string; dashed?: boolean; at: Point }[]>([]);
const messages = ref<(Message & { key: number })[]>([]);
let count = 0;
let sizes: ResizeObserver | undefined;

const overlap = (a0: number, a1: number, b0: number, b1: number) => {
  const [low, high] = [Math.max(a0, b0), Math.min(a1, b1)];
  return high - low > 16 ? (low + high) / 2 : undefined;
};

function route(a: DOMRect, b: DOMRect, around?: boolean): Point[] {
  const beside = a.right <= b.left || b.right <= a.left;
  if (around && beside) {
    const top = Math.min(a.top, b.top) - 20;
    return [[a.left + a.width / 2, a.top], [a.left + a.width / 2, top], [b.left + b.width / 2, top], [b.left + b.width / 2, b.top]];
  }
  if (around) {
    const side = Math.max(a.right, b.right) + 14;
    return [[a.right, a.top + a.height / 2], [side, a.top + a.height / 2], [side, b.top + b.height / 2], [b.right, b.top + b.height / 2]];
  }
  const above = a.bottom <= b.top || b.bottom <= a.top;
  if (above) {
    const [y0, y1] = a.bottom <= b.top ? [a.bottom, b.top] : [a.top, b.bottom];
    const x = overlap(a.left, a.right, b.left, b.right);
    if (x !== undefined) return [[x, y0], [x, y1]];
    const [x0, x1] = [a.left + a.width / 2, b.left + b.width / 2];
    return [[x0, y0], [x0, (y0 + y1) / 2], [x1, (y0 + y1) / 2], [x1, y1]];
  }
  const [x0, x1] = a.right <= b.left ? [a.right, b.left] : [a.left, b.right];
  const y = overlap(a.top, a.bottom, b.top, b.bottom);
  if (y !== undefined) return [[x0, y], [x1, y]];
  const [y0, y1] = [a.top + a.height / 2, b.top + b.height / 2];
  return [[x0, y0], [(x0 + x1) / 2, y0], [(x0 + x1) / 2, y1], [x1, y1]];
}

const toward = ([x, y]: Point, [p, q]: Point, by: number): Point => {
  const length = Math.hypot(p - x, q - y) || 1;
  const part = Math.min(by, length / 2) / length;
  return [x + (p - x) * part, y + (q - y) * part];
};

function draw(points: Point[]) {
  let d = `M${points[0]}`;
  for (let i = 1; i < points.length - 1; i++)
    d += `L${toward(points[i], points[i - 1], 9)}Q${points[i]} ${toward(points[i], points[i + 1], 9)}`;
  return `${d}L${points.at(-1)}`;
}

function tip(points: Point[]) {
  const [end, before] = [points.at(-1)!, points.at(-2)!];
  const [x, y] = toward(end, before, 6);
  const [dx, dy] = [end[0] - x, end[1] - y];
  return `M${[x - dy * 0.75, y + dx * 0.75]}L${end}L${[x + dy * 0.75, y - dx * 0.75]}`;
}

function lay() {
  const stage = svg.value?.parentElement;
  if (!stage) return;
  const origin = stage.getBoundingClientRect();
  const box = (name: string) => {
    const rect = stage.querySelector(`[data-node="${name}"]`)?.getBoundingClientRect();
    return rect?.width ? new DOMRect(rect.x - origin.x, rect.y - origin.y, rect.width, rect.height) : undefined;
  };
  const all = [...stage.querySelectorAll<HTMLElement>("[data-node]")].flatMap((node) => box(node.dataset.node!) ?? []);
  lines.value = props.wires.flatMap(({ id, from, to, around, arrow, label, dashed }) => {
    const [a, b] = [box(from), box(to)];
    if (!a || !b) return [];
    let points = route(a, b, around);
    // A straight way down that another part stands in goes round it, and then there is no place for its label.
    const [x, high, low] = [points[0][0], Math.min(points[0][1], points[1][1]), Math.max(points[0][1], points[1][1])];
    const blocked = points.length === 2 && all.some((r) => r.left < x && x < r.right && r.top >= high && r.bottom <= low);
    if (blocked) points = route(a, b, true);
    const middle = points.length >> 1;
    const at: Point = [(points[middle - 1][0] + points[middle][0]) / 2, (points[middle - 1][1] + points[middle][1]) / 2];
    return [{ id, d: draw(points), tip: arrow ? tip(points) : "", label: blocked ? undefined : label, dashed, at }];
  });
}

onMounted(() => {
  const stage = svg.value?.parentElement;
  if (!stage) return;
  sizes = new ResizeObserver(lay);
  sizes.observe(stage);
  for (const node of stage.querySelectorAll("[data-node]")) sizes.observe(node);
  lay();
});
onBeforeUnmount(() => sizes?.disconnect());

async function send(sent: Message, ms = 720) {
  const line = svg.value?.querySelector<SVGPathElement>(`[data-wire="${sent.wire}"]`);
  if (!line) return;
  const key = ++count;
  messages.value.push({ ...sent, key });
  await nextTick();
  const chip = layer.value?.querySelector<HTMLElement>(`[data-key="${key}"]`);
  const length = line.getTotalLength();
  // On a line that ends upright a message stays between the parts, so that it covers no text of theirs.
  const [a, b] = [line.getPointAtLength(length - 1), line.getPointAtLength(length)];
  const short = Math.abs(b.y - a.y) > Math.abs(b.x - a.x) ? Math.min(17, length / 2) : 0;
  const frames = Array.from({ length: 13 }, (_, index) => {
    const part = index / 12;
    const { x, y } = line.getPointAtLength(short + (sent.back ? 1 - part : part) * (length - 2 * short));
    return { transform: `translate(${x}px, ${y}px) translate(-50%, -50%)` };
  });
  const travel = chip?.animate(frames, { duration: ms, easing: "cubic-bezier(0.77, 0, 0.175, 1)", fill: "both" });
  chip?.animate([{ opacity: 0 }, { opacity: 1, offset: 0.2 }, { opacity: 1 }], { duration: ms, fill: "both" });
  await travel?.finished.catch(() => {});
  if (sent.refused) {
    chip?.classList.add("is-refused");
    await new Promise((done) => setTimeout(done, 700));
  }
  await chip?.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 160, delay: 60, fill: "forwards" }).finished.catch(() => {});
  messages.value = messages.value.filter((each) => each.key !== key);
}
defineExpose({ send, clear: () => (messages.value = []) });
</script>

<template>
  <svg ref="svg" class="wires" aria-hidden="true">
    <g v-for="line in lines" :key="line.id" class="wire" :class="{ 'is-lit': lit?.includes(line.id), 'is-cut': cut?.includes(line.id), 'is-dashed': line.dashed }">
      <path :data-wire="line.id" :d="line.d" />
      <path class="over" :d="line.d" pathLength="1" />
      <path v-if="line.tip" class="tip" :d="line.tip" />
    </g>
  </svg>
  <div ref="layer" class="messages" aria-hidden="true">
    <span
      v-for="line in lines.filter(({ label }) => label)"
      :key="line.id"
      class="wire-label"
      :class="{ 'is-lit': lit?.includes(line.id) }"
      :style="{ transform: `translate(${line.at[0]}px, ${line.at[1]}px) translate(-50%, -50%)` }"
      >{{ line.label }}</span
    >
    <span v-for="message in messages" :key="`m${message.key}`" class="message" :data-key="message.key">{{ message.label }}</span>
  </div>
</template>
