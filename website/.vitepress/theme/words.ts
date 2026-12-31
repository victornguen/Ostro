import { useData } from "vitepress";
import { computed } from "vue";
import { words } from "./diagrams/strings.ts";

export function useWords() {
  const { lang } = useData();
  return computed(() => words[lang.value === "ru" ? "ru" : "en"]);
}

const escaped = (text: string) => text.replace(/&/g, "&amp;").replace(/</g, "&lt;");
// `code` in our own strings, for v-html.
export const marked = (text: string) => escaped(text).replace(/`([^`]+)`/g, "<code>$1</code>");

export const labels: Record<string, string> = {
  "Main Navigation": "Основная навигация",
  "Sidebar Navigation": "Навигация в боковой панели",
  Pager: "Соседние страницы",
  "mobile navigation": "Меню",
  "extra navigation": "Дополнительно",
  "toggle section": "Свернуть или развернуть раздел",
};
