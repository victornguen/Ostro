import { onMounted, ref } from "vue";

// Whether things move is on <html data-motion>, set before the first paint (see the config). The server renders "full".
const reduced = ref(false);
let known = false;

function stored() {
  try {
    return localStorage.getItem("motion");
  } catch {
    return null; // storage may be refused: the choice then lasts for the page
  }
}
function show(less: boolean) {
  reduced.value = less;
  document.documentElement.dataset.motion = less ? "reduced" : "full";
}

export function useMotion() {
  onMounted(() => {
    if (known) return;
    known = true;
    show(document.documentElement.dataset.motion === "reduced");
    matchMedia("(prefers-reduced-motion: reduce)").addEventListener("change", ({ matches }) => {
      if (stored() === null) show(matches);
    });
  });
  function choose(less: boolean) {
    show(less);
    try {
      localStorage.setItem("motion", less ? "reduced" : "full");
    } catch {}
  }
  return { reduced, choose };
}
