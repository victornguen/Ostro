import type { Theme } from "vitepress";
import DefaultTheme from "vitepress/theme-without-fonts";
import KillDots from "./components/KillDots.vue";
import MoveFacts from "./components/MoveFacts.vue";
import RefFigure from "./components/RefFigure.vue";
import WhyFigure from "./components/WhyFigure.vue";
import BatchSteps from "./diagrams/BatchSteps.vue";
import Failover from "./diagrams/Failover.vue";
import FlowGraph from "./diagrams/FlowGraph.vue";
import HomeHero from "./diagrams/HomeHero.vue";
import LimitQueue from "./diagrams/LimitQueue.vue";
import Pieces from "./diagrams/Pieces.vue";
import RunSteps from "./diagrams/RunSteps.vue";
import StartLanes from "./diagrams/StartLanes.vue";
import TaskStates from "./diagrams/TaskStates.vue";
import TimeLine from "./diagrams/TimeLine.vue";
import ValueSteps from "./diagrams/ValueSteps.vue";
import { labels } from "./words";
import Layout from "./Layout.vue";
import "./tokens.css";
import "./site.css";
import "./diagrams.css";
import "./home.css";
import "./inner.css";

const inPages = {
  BatchSteps,
  Failover,
  FlowGraph,
  HomeHero,
  KillDots,
  LimitQueue,
  MoveFacts,
  Pieces,
  RefFigure,
  RunSteps,
  StartLanes,
  TaskStates,
  TimeLine,
  ValueSteps,
  WhyFigure,
};

export default {
  extends: DefaultTheme,
  Layout,
  enhanceApp({ app, router }) {
    // Called in place of the default theme's fixed labels, see `labels` in the config.
    app.config.globalProperties.$label = (english: string) => (router.route.path.startsWith("/ru") && labels[english]) || english;
    for (const [name, component] of Object.entries(inPages)) app.component(name, component);
  },
} satisfies Theme;
