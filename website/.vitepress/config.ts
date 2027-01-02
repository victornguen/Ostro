import { defineConfig, type DefaultTheme, type Plugin } from "vitepress";
import { PRODUCT } from "../project";

const named = (text: string) => text.replaceAll("%product%", PRODUCT);

// Before the first paint: whether things move, and that scripts run. Diagrams show their captions as a list without them.
const FIRST = `(function(){var d=document.documentElement,m;d.classList.add("js");try{m=localStorage.getItem("motion")}catch(e){}
if(m!=="full"&&m!=="reduced")m=matchMedia("(prefers-reduced-motion: reduce)").matches?"reduced":"full";d.dataset.motion=m})()`;

// The default theme's labels that no setting reaches: each becomes a look-up in `words` by the page's language.
const LABELS: Record<string, [english: string, inPlace: string][]> = {
  "VPNavBarMenu.vue": [["Main Navigation", "Main Navigation"]],
  "VPSidebar.vue": [["Sidebar Navigation", "Sidebar Navigation"]],
  "VPDocFooter.vue": [["Pager", ">Pager<"]],
  "VPNavBarHamburger.vue": [["mobile navigation", 'aria-label="mobile navigation"']],
  "VPNavBarExtra.vue": [["extra navigation", 'label="extra navigation"']],
  "VPSidebarItem.vue": [["toggle section", 'aria-label="toggle section"']],
};
const labels: Plugin = {
  name: "labels",
  enforce: "pre",
  transform(code, id) {
    const file = /theme-default\/components\/(\w+\.vue)$/.exec(id)?.[1];
    for (const [english, inPlace] of (file && LABELS[file]) || []) {
      if (!code.includes(inPlace)) throw new Error(`${file} has no "${inPlace}" any more`);
      const said = `$label('${english}')`;
      code = code.replace(inPlace, inPlace.includes("=") ? `:${inPlace.replace(/".*"/, `"${said}"`)}` : inPlace.replace(english, `{{ ${said} }}`));
    }
    return code;
  },
};

// A new page is one more line here: its path, then its name in English and in Russian.
type Entry = [path: string, en: string, ru: string];
const SECTIONS: { en: string; ru: string; pages: Entry[] }[] = [
  {
    en: "Start",
    ru: "Начало",
    pages: [
      ["how-it-works", "How it works", "Как это работает"],
      ["quick-start", "Quick start", "Быстрый старт"],
    ],
  },
  {
    en: "Learn",
    ru: "Понятия",
    pages: [
      ["learn/flows-and-tasks", "Flows and tasks", "Потоки и задачи"],
      ["learn/runs-and-attempts", "Runs and attempts", "Запуски и попытки"],
      ["learn/journal", "The journal", "Журнал"],
      ["learn/leader-and-standbys", "Leader and standbys", "Лидер и резервные узлы"],
      ["learn/geo-distribution", "Several regions", "Несколько регионов"],
      ["learn/agents", "Agents", "Агенты"],
      ["learn/limits", "Limits and pools", "Лимиты и пулы"],
      ["learn/data", "How data moves between tasks", "Как данные переходят между задачами"],
      ["learn/schedules", "Schedules", "Расписания"],
      ["learn/what-a-worker-runs", "What a worker runs", "Что выполняет воркер"],
    ],
  },
  {
    en: "Guides",
    ru: "Руководства",
    pages: [
      ["guides/write-a-flow", "Write a flow", "Написать поток"],
      ["guides/test-a-flow", "Test a flow", "Протестировать поток"],
      ["guides/command-tasks", "Command tasks", "Задачи-команды"],
      ["guides/secrets-and-connections", "Secrets and connections", "Секреты и подключения"],
      ["guides/rust-and-go", "Write a flow in Rust or Go", "Написать поток на Rust или Go"],
      ["guides/local-stack", "Run the local stack", "Запустить локальный стек"],
      ["guides/publish-and-run", "Publish and run a flow", "Опубликовать и запустить поток"],
      ["guides/published-code", "Publish code with a flow", "Опубликовать код вместе с потоком"],
      ["guides/console", "Use the console", "Работа с консолью"],
      ["guides/tokens", "Ask callers for a token", "Требовать токен"],
      ["guides/sign-in", "Connect your sign-in", "Подключить вход компании"],
      ["guides/browser-sign-in", "Sign in from a browser", "Вход из браузера"],
      ["guides/roles", "Who may do what", "Кто что может"],
      ["guides/policy-service", "A service that decides", "Сервис, который решает"],
      ["guides/audit", "Who did what", "Кто что сделал"],
      ["guides/retention", "How long data is kept", "Сколько хранятся данные"],
      ["guides/pause-a-schedule", "Pause a schedule", "Приостановить расписание"],
      ["guides/yugabytedb", "Keep the journal in YugabyteDB", "Хранить журнал в YugabyteDB"],
    ],
  },
  {
    en: "Reference",
    ru: "Справочник",
    pages: [
      ["reference/sdk", "SDK", "SDK"],
      ["reference/testing", "Test kit", "Набор для тестов"],
      ["reference/cli", "Command line", "Командная строка"],
      ["reference/settings", "Settings", "Настройки"],
      ["reference/facts", "Facts", "Факты"],
    ],
  },
  {
    en: "Internals",
    ru: "Устройство",
    pages: [
      ["internals/guarantees", "Guarantees", "Гарантии"],
      ["internals/measurements", "Measurements", "Измерения"],
      ["internals/compared-with-airflow", "Compared with Airflow", "Сравнение с Airflow"],
      ["internals/decisions", "Decisions", "Решения"],
      ["internals/not-built", "What is not built", "Чего еще нет"],
    ],
  },
];

// The bar names each section and opens its first page; the sidebar lists every page under its section.
function menus(lang: "en" | "ru") {
  const at = (path: string) => (lang === "en" ? `/${path}` : `/ru/${path}`);
  const name = (entry: Entry) => (lang === "en" ? entry[1] : entry[2]);
  const [start, ...rest] = SECTIONS;
  const nav: DefaultTheme.NavItemWithLink[] = [
    ...start.pages.map((entry) => ({ text: name(entry), link: at(entry[0]) })),
    ...rest.map((section) => ({
      text: section[lang],
      link: at(section.pages[0][0]),
      activeMatch: `^${at(section.pages[0][0].split("/")[0])}/`,
    })),
  ];
  const sidebar: DefaultTheme.SidebarItem[] = SECTIONS.map((section) => ({
    text: section[lang],
    items: section.pages.map((entry) => ({ text: name(entry), link: at(entry[0]) })),
  }));
  return { nav, sidebar };
}

// Where the site is served from: "/" on one's own machine, "/<repository>/" where it is published.
const BASE = process.env.DOCS_BASE ?? "/";

export default defineConfig({
  base: BASE,
  title: PRODUCT,
  cleanUrls: true,
  vite: { plugins: [labels] },
  head: [
    ["link", { rel: "icon", type: "image/svg+xml", href: `${BASE}icon.svg` }],
    ["meta", { name: "theme-color", content: "#0b2a4a" }],
    ["script", {}, FIRST],
  ],
  markdown: {
    theme: { light: "github-light-high-contrast", dark: "github-dark-default" },
    // The default theme shouts these. A Russian page names its own, since this is set once for the site.
    container: { warningLabel: "Warning", infoLabel: "Note", tipLabel: "Tip", dangerLabel: "Danger", detailsLabel: "Details" },
    config(md) {
      md.core.ruler.before("normalize", "product", (state) => {
        state.src = named(state.src);
      });
      // Labels that Markdown writes itself, on the Russian pages.
      const russian = (env: { relativePath?: string }) => env.relativePath?.startsWith("ru/");
      md.core.ruler.push("labels", (state) => {
        if (!russian(state.env)) return;
        for (const link of state.tokens.flatMap(({ children }) => children ?? []))
          if (link.attrGet("class") === "header-anchor")
            link.attrSet("aria-label", link.attrGet("aria-label")!.replace("Permalink to", "Ссылка на раздел"));
      });
      // A table wider than a narrow screen scrolls inside its own sheet, and the page stays still.
      // The sheet takes the focus that the default theme gives a table, so that the keyboard can scroll it.
      md.renderer.rules.table_open = () => '<div class="table-sheet" tabindex="0"><table>\n';
      md.renderer.rules.table_close = () => "</table></div>\n";
      const fence = md.renderer.rules.fence!;
      md.renderer.rules.fence = (...args) => {
        const html = fence(...args);
        return russian(args[3]) ? html.replace('title="Copy Code"', 'title="Скопировать код"') : html;
      };
    },
  },
  transformPageData(page) {
    const frontmatter = JSON.parse(named(JSON.stringify(page.frontmatter)));
    return { frontmatter, title: named(page.title), description: named(page.description) };
  },
  themeConfig: {
    logo: { src: "/icon.svg", alt: "" },
    search: {
      provider: "local",
      options: {
        locales: {
          ru: {
            translations: {
              button: { buttonText: "Поиск", buttonAriaLabel: "Поиск" },
              modal: {
                displayDetails: "Показать подробности",
                resetButtonTitle: "Очистить",
                backButtonTitle: "Закрыть поиск",
                noResultsText: "Ничего не найдено:",
                footer: {
                  selectText: "открыть",
                  selectKeyAriaLabel: "Enter",
                  navigateText: "выбрать",
                  navigateUpKeyAriaLabel: "стрелка вверх",
                  navigateDownKeyAriaLabel: "стрелка вниз",
                  closeText: "закрыть",
                  closeKeyAriaLabel: "Escape",
                },
              },
            },
          },
        },
      },
    },
  },
  locales: {
    root: {
      label: "English",
      lang: "en",
      description: "A workflow orchestrator that records every decision as a fact in Postgres before it acts on it.",
      themeConfig: {
        ...menus("en"),
        outline: { level: [2, 3], label: "On this page" },
      },
    },
    ru: {
      label: "Русский",
      lang: "ru",
      description: "Оркестратор, который сначала записывает каждое решение как факт в Postgres, а потом действует.",
      themeConfig: {
        ...menus("ru"),
        outline: { level: [2, 3], label: "На этой странице" },
        docFooter: { prev: "Предыдущая страница", next: "Следующая страница" },
        darkModeSwitchLabel: "Тема",
        lightModeSwitchTitle: "Включить светлую тему",
        darkModeSwitchTitle: "Включить темную тему",
        sidebarMenuLabel: "Меню",
        returnToTopLabel: "Наверх",
        langMenuLabel: "Сменить язык",
        skipToContentLabel: "Перейти к содержанию",
      },
    },
  },
});
