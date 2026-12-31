<script setup lang="ts">
// A leader stops and another takes over: decision record 0008. A takeover changes the lease's row and writes no fact.
import { computed, ref } from "vue";
import StateBadge from "../components/StateBadge.vue";
import { useWords } from "../words";
import { CHAIN_RUN, fold, written } from "./journal.ts";
import JournalStrip from "./JournalStrip.vue";
import { type Beat, usePlayer } from "./player.ts";
import Steps from "./Steps.vue";
import Wires from "./Wires.vue";

type Role = "leads" | "standby" | "silent" | "taking" | "refused";
type Scene = { one: Role; two: Role; epoch: number; holder: string; over: boolean; cut: string[] };

const words = useWords();
const stage = ref<HTMLElement>();
const wires = ref<InstanceType<typeof Wires>>();
// The run of `chain` up to where `slow` is assigned.
const before = written(CHAIN_RUN.slice(0, 8));

const lines = [
  { id: "agent-one", from: "agent", to: "one" },
  { id: "agent-two", from: "agent", to: "two" },
  { id: "one", from: "one", to: "database" },
  { id: "two", from: "two", to: "database" },
  { id: "three", from: "three", to: "database" },
];

const steps = (): Beat<Scene>[][] => {
  const { write, ask, up, result, facts } = words.value.failover.messages;
  const read = (wire: string) => ({ wire, label: facts, back: true });
  return [
    [
      { send: [{ wire: "one", label: write }], facts: [{ kind: "TaskRunning", task: "slow" }] },
      { send: [read("two"), read("three")] },
    ],
    [{ scene: { one: "silent", cut: ["agent-one", "agent-two", "one"] } }, { scene: { over: true } }],
    [
      { send: [{ wire: "two", label: ask }], scene: { two: "taking", epoch: 8, holder: "server-2", over: false } },
    ],
    [
      { send: [read("two")], scene: { two: "leads", cut: ["agent-one", "one"] } },
      { send: [{ wire: "agent-two", label: up }] },
    ],
    [
      { scene: { cut: ["agent-one"] } },
      { send: [{ wire: "one", label: write, refused: true }], scene: { one: "refused" } },
    ],
    [
      { scene: { one: "standby" }, send: [{ wire: "agent-two", label: result }] },
      {
        send: [{ wire: "two", label: ask }],
        facts: [
          { kind: "TaskSucceeded", task: "slow", attempt: 1 },
          { kind: "TaskReady", task: "total" },
          { kind: "TaskAssigned", task: "total", attempt: 1 },
        ],
      },
      { send: [read("one"), read("three")] },
    ],
  ];
};

const { step, playing, facts, folded, scene, play, pause, go } = usePlayer<Scene>({
  steps,
  scene: { one: "leads", two: "standby", epoch: 7, holder: "server-1", over: false, cut: ["agent-two"] },
  before,
  wires,
  stage,
  length: (at) => words.value.failover.captions[at].text.length,
});
const slow = computed(() => fold(folded.value).tasks.slow);
const servers = computed(() => [
  { node: "one", name: "server-1", role: scene.value.one },
  { node: "two", name: "server-2", role: scene.value.two },
  { node: "three", name: "server-3", role: "standby" as Role },
]);
</script>

<template>
  <Steps :label="words.failover.label" :captions="words.failover.captions" :step="step" :playing="playing" @go="go" @play="play()" @pause="pause">
    <div ref="stage" class="stage failover-stage">
      <Wires ref="wires" :wires="lines" :cut="scene.cut" />
      <div class="part failover-agent" aria-hidden="true" data-node="agent">
        <strong>{{ words.failover.agent }}</strong>
        <div class="row">
          <code>slow #1</code>
          <StateBadge :state="slow.state" :word="words.states[slow.state]" />
        </div>
      </div>
      <div v-for="server in servers" :key="server.node" class="part failover-server" aria-hidden="true" :class="`is-${server.role}`" :data-node="server.node">
        <strong>{{ server.name }}</strong>
        <StateBadge v-if="server.role === 'refused'" state="fail" :word="words.failover.roles.refused" />
        <StateBadge v-else-if="server.role === 'silent'" state="off" :word="words.failover.roles.silent" />
        <span v-else class="role">{{ words.failover.roles[server.role] }}</span>
      </div>
      <div class="database on-shell" data-node="database">
        <div class="lease" aria-hidden="true" :class="{ 'is-over': scene.over }">
          <strong>{{ words.failover.lease }}</strong>
          <span>{{ words.failover.epoch }} <b :key="scene.epoch">{{ scene.epoch }}</b></span>
          <span>{{ words.failover.holder }} <b :key="scene.holder">{{ scene.holder }}</b></span>
          <span class="until">{{ scene.over ? words.failover.over : words.failover.held }}</span>
        </div>
        <JournalStrip :facts="facts" />
      </div>
    </div>
  </Steps>
</template>
