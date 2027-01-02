// Every word that a component shows, in both languages. Pages hold their own prose. `code` in a caption is set in mono.
import type { State } from "./journal.ts";

export type Caption = { title: string; text: string };

const en = {
  motion: { label: "Motion", full: "full", reduced: "reduced" },
  states: {
    pending: "Waiting",
    ready: "Ready",
    assigned: "Assigned",
    running: "Running",
    retryWait: "Waiting to retry",
    succeeded: "Succeeded",
  } as Record<State, string>,
  run: { none: "Queued", running: "Running", succeeded: "Succeeded" },
  attempt: (n: number) => `attempt ${n}`,
  attemptFailed: (n: number) => `attempt ${n} failed`,
  returned: "returned",
  journal: "Journal",
  journalEmpty: "No facts yet",
  steps: { play: "Play", pause: "Pause", again: "Play again", previous: "Previous step", next: "Next step", step: "Step" },
  hero: {
    flow: "Flow",
    note: "An example flow, slowed down. The task `flaky` fails its first attempt on purpose.",
    leader: "Leader",
    lease: (batch: number) => `lease renewed by batch ${batch}`,
    worker: "Worker",
    idle: "free for the next attempt",
    alt: "Animation: the leader writes batches of facts to the journal, a ribbon that runs away into the distance. Above it are a worker and the flow chain, whose four tasks, double, flaky, slow and total, run one after another. Each step is first written to the journal as facts, and only then do the task and the worker change their state. The task flaky fails its first attempt, waits and succeeds in its second.",
  },
  pieces: {
    label: "The parts of the system and what travels between them",
    hint: { title: "What talks to what", text: "Point at a part, or select it, to see what it talks to and what travels there." },
    names: {
      console: ["Console", "in the browser"],
      cli: ["Command line", "publish, trigger"],
      leader: ["server-1", "leads"],
      standbyA: ["server-2", "standby"],
      standbyB: ["server-3", "standby"],
      journal: ["Postgres", "the journal and the lease"],
      agent: ["Agent", "one on each worker"],
      storage: ["Object storage", "S3-compatible"],
    },
    host: "Runner host",
    process: "attempt",
    wires: { browser: "gRPC-web", cli: "gRPC", stream: "gRPC", facts: "facts", publish: "source, code", read: "logs, source", values: "values, logs" },
    captions: {
      console: {
        title: "Console",
        text: "The browser talks to one server over gRPC-web, and any server will do. Runs and tasks come from the journal that each server folds, logs and source from object storage. A standby passes a trigger or a cancel on to the leader.",
      },
      cli: {
        title: "Command line",
        text: "Publishes flows, starts runs and cancels them. It speaks gRPC, and only the leader accepts a change. Publishing first puts the source of the tasks, and code that was packed, in object storage.",
      },
      leader: {
        title: "The leader",
        text: "The one server that decides. It writes its decisions to Postgres in batches and sends a message only after the facts behind it are committed. It runs no code of yours.",
      },
      standby: {
        title: "The standbys",
        text: "They read every new fact and fold it into the same state as the leader's. They answer reads, and each asks for the lease in case it has run out.",
      },
      journal: {
        title: "Postgres",
        text: "Holds the facts in one numbered sequence, and the lease: one row that says which server leads and in which epoch. The standbys are notified of each batch once it has committed.",
      },
      agent: {
        title: "The agent",
        text: "One process on each worker. It keeps one gRPC stream open to the leader and gets its work there. The runner host beside it forks a process for each attempt. The host and each process talk to the agent over a Unix socket, in lines of JSON.",
      },
      storage: {
        title: "Object storage",
        text: "Keeps values passed by reference, what tasks print, and published source and code. A task's process writes and reads its values through URLs that the agent signs for 15 minutes. The agent uploads the logs. The servers read logs and source for the console.",
      },
    } as Record<string, Caption>,
  },
  life: {
    label: "The life of one run, step by step",
    trigger: ["Trigger", "a person"],
    leader: "Leader",
    folded: "the run, folded from the journal",
    agent: "Agent",
    host: "Runner host",
    process: {
      none: "no process",
      ready: "forked, waits for the start",
      running: "the function runs",
      done: "answered",
    },
    messages: {
      trigger: "Trigger",
      reply: "run id",
      commit: "commit",
      assign: "Assign",
      accepted: "Accepted",
      start: "Start",
      result: "Result",
      settled: "Settled",
    },
    captions: [
      {
        title: "A trigger arrives",
        text: "A person starts the flow `orders`. The request goes to the leader, the one server that decides. Nothing is recorded yet. (A schedule that comes due starts a run inside the leader, in the same way.)",
      },
      {
        title: "The leader decides and commits",
        text: "Four facts go into the journal as one batch: the run is created and started, its first task is ready, and that task is assigned to an agent with room. A batch is one transaction. It passes only while this leader still holds the lease.",
      },
      {
        title: "Only after the commit do messages leave",
        text: "Now the caller learns the run's id, and the agent gets `Assign`. This order is an invariant: nobody is ever told of a decision that is not in the journal.",
      },
      {
        title: "The agent prepares a process",
        text: "Its runner host forks a process for this attempt, and the process finds the task's function without calling it. The agent answers `Accepted`.",
      },
      {
        title: "The start is recorded, then given",
        text: "The leader commits `TaskRunning` and only then sends `Start`. So a task's function never runs unless the journal already says that it does.",
      },
      {
        title: "The function runs",
        text: "The agent notes the attempt on its own disk and tells the process to go. While the function runs, the agent keeps renewing the attempt's lease. This task returns a table, which its process writes to object storage.",
      },
      {
        title: "The result comes back",
        text: "The agent saves the result to its disk, then sends it until the leader answers `Settled`. One batch records that the task succeeded and that the next one is ready and assigned. Of the table, the journal gets a reference.",
      },
      {
        title: "The next task takes the same path",
        text: "`order_total` is offered, accepted, recorded as running and started. It reads the table from object storage by the reference it was given.",
      },
      {
        title: "The run ends",
        text: "The last result and the end of the run are one batch. Eleven facts tell the whole run, and whoever folds them in order arrives at the same state.",
      },
    ] as Caption[],
  },
  failover: {
    label: "What happens when the leader stops, step by step",
    agent: "Agent",
    roles: { leads: "Leads", standby: "Standby", silent: "Silent", taking: "Takes over", refused: "Write refused" },
    epoch: "epoch",
    holder: "held by",
    lease: "Lease",
    held: "renewed by each batch",
    over: "ran out",
    messages: { write: "epoch 7", ask: "epoch 8", up: "Up", result: "Result", facts: "facts" },
    captions: [
      {
        title: "One server leads",
        text: "`server-1` holds the lease, one row in Postgres, in epoch 7. Each batch it writes names that epoch and renews the lease for 5 seconds. The standbys fold the same facts.",
      },
      {
        title: "The leader goes silent",
        text: "Nobody renews the lease, and it runs out. No new decision is made meanwhile. The task goes on running: its attempt has a lease of its own, 5 minutes unless the flow says otherwise.",
      },
      {
        title: "A standby takes the lease",
        text: "Standbys ask for the lease every 100 ms. `server-2` gets it, in epoch 8. Only the row changes: a takeover writes no fact.",
      },
      {
        title: "It reads the journal to its end",
        text: "Before it decides anything, `server-2` has folded every fact up to the last. So it knows what the old leader had recorded. The agent connects to it and says which attempts it holds.",
      },
      {
        title: "The old leader is refused",
        text: "`server-1` wakes up and tries to write in epoch 7. The lease row says 8, so nothing is written. It drops the state it had and builds it again from the journal before it follows.",
      },
      {
        title: "The task ends once",
        text: "The agent gives the result to `server-2`, which records it and assigns the next task. One attempt ran, and one result was accepted.",
      },
    ] as Caption[],
  },
  moves: { reads: "Nothing is added to the journal." },
  kills: {
    title: "From the kill to the next lease, 100 kills",
    lease: "lease length, 5 s",
    seconds: "s",
    alt: "Dot plot: each of the 100 kills is a dot. All lie between 4.95 and 5.11 seconds, half of them at or below 5.025 seconds.",
  },
  reference: {
    writer: "a table of rows",
    storage: "Object storage",
    fact: "In the journal",
    fields: ["address", "version", "size", "checksum", "schema"],
    alt: "The task extract_orders writes its table to object storage. The fact TaskSucceeded holds only a reference to it: address, version, size, checksum and schema.",
  },
  why: {
    rows: [
      ["flaky", "retryWait", "Attempt 1 failed: RuntimeError: the first attempt fails on purpose."],
      ["slow", "pending", "Waiting for flaky."],
      ["order_total", "ready", "No agent of pool default has room."],
    ] as [string, State, string][],
    alt: "Three waiting tasks as the console words them, each with its reason.",
  },
  start: {
    label: "Three steps to a start, one after another",
    ready: "a process is forked and waits",
    record: "writes a record to its disk",
    running: "the function runs",
    captions: [
      {
        title: "Assigned",
        text: "The leader commits `TaskAssigned` and only then sends `Assign`. The agent has a process forked and made ready, without calling the task's function. Then the agent answers `Accepted`.",
      },
      {
        title: "Accepted",
        text: "The leader commits `TaskRunning` and only then sends `Start`. If the acceptance does not come within 10 seconds, it records `AssignmentAbandoned` instead, and the task is ready again.",
      },
      {
        title: "Started",
        text: "The agent first writes a record of the attempt to its own disk. Then it tells the process to go. A restarted agent finds that record and knows what it had started.",
      },
    ] as Caption[],
  },
  value: {
    label: "A value by reference, from one worker to the next, step by step",
    workers: ["worker 1", "worker 2"],
    knows: "has the reference",
    doing: {
      none: "no process",
      ready: "forked, waits",
      writes: "writes a temporary file",
      asked: "has a URL for 15 min",
      wrote: "answered",
      reads: "wants its input",
      read: "reads the rows",
    },
    empty: "nothing yet",
    stored: "one version",
    reference: "The fact holds the reference:",
    messages: { schema: "name, schema", answer: "version, size", rows: "rows" },
    captions: [
      {
        title: "The function returns",
        text: "The runner checks each row against the declared type and writes it to a temporary file on the worker. A generator is never held in memory as a whole.",
      },
      {
        title: "The task asks for a place to write",
        text: "Its agent signs a URL for this one object, good for 15 minutes. The task gets the URL and not the storage secret.",
      },
      {
        title: "The task uploads",
        text: "The rows go straight to object storage. The task then answers with the output's name and schema, and says nothing about where the object is or how large.",
      },
      {
        title: "The agent asks storage itself",
        text: "It does not take the task's word for it. From the store's answer it builds the reference: address, version, size and checksum. If nothing is there, the attempt fails.",
      },
      {
        title: "The leader records the reference",
        text: "`TaskSucceeded` holds the reference and none of the rows. The same batch makes the next task ready and assigns it, and the assignment carries the reference to the other worker.",
      },
      {
        title: "The reader gets that very version",
        text: "Once started, it asks its own agent for a URL. The URL names the recorded version, so a later write to the same key does not change what is read.",
      },
    ] as Caption[],
  },
  batch: {
    label: "From a decision to a message, step by step",
    client: "Client",
    phases: { open: "open batch", writing: "being written", committed: "committed", sent: "committed" },
    none: "no batch yet",
    held: { open: "wait for the commit", writing: "wait for the commit", committed: "may leave now", sent: "have left" },
    captions: [
      {
        title: "Decisions fill a batch",
        text: "A trigger and a result arrive within 10 milliseconds. Their six facts wait in one open batch, and with them what may be said only afterwards: the run's id, `Assign` and `Settled`.",
      },
      {
        title: "One transaction",
        text: "The batch is written whole or not at all, and only while the lease row still names this leader's epoch. Meanwhile the next decision goes into the next batch.",
      },
      {
        title: "Only now do the messages leave",
        text: "The client learns the run's id, and the agent gets its messages, in the order of the decisions. `Start` stays where it is: its fact is not committed yet.",
      },
      {
        title: "The next batch follows",
        text: "`TaskRunning` is committed, then `Start` leaves. If a batch is refused by the fence, nothing that waits for it is ever sent, and the leader steps down.",
      },
    ] as Caption[],
  },
  limits: {
    limit: "Limit",
    held: "3 of 4 held",
    queue: "Ready tasks, the longest waiting first",
    needs: ["needs 3", "needs 1", "names no limit"],
    // The first two are the console's words.
    reasons: [
      "Limit warehouse is full: 3 of 4 held.",
      "Limit warehouse is kept for a task ahead of this one that needs more than is free.",
      "Goes to an agent that has room.",
    ],
    note: "One slot is free, and `small_query` would fit into it. But `big_query` has waited longer and needs three. So the slot is kept for it, or light tasks could pass it for ever.",
    alt: "The limit warehouse has 4 slots, 3 of them held. Three ready tasks, the longest waiting first. big_query needs 3 slots, which is two more than are free, so it waits. small_query needs 1 and would fit, but the free slot is kept for big_query, so it waits too. send_mail names no limit and is assigned to an agent.",
  },
  taskStates: {
    label: "The states of a task and the facts that lead into them",
    cancel: "If the run is cancelled",
    from: "from",
    hint: { title: "Every change of state is a fact", text: "Point at a state, or select it, to see which facts lead into it, and from where." },
    told: {
      pending: "All tasks of a run begin here once it starts. The task waits for the tasks before it.",
      ready: "The tasks before it ended as its rule asks, or the wait for a retry is over. `AssignmentAbandoned` brings it back when an assignment led to no start: for example, the agent did not accept in time, or it is gone.",
      assigned: "The leader chose an agent, and the task takes its slots. The fact carries the number of the attempt.",
      running: "The agent accepted. It is told to start only after this fact is committed.",
      succeeded: "One result was accepted, and the task never leaves this state. It usually comes from `running`. A suspected attempt can still bring it here from `retry_wait` or `ready`, until a new one is assigned.",
      retry_wait: "The attempt failed, or was silent past its lease and the margin, and the task may try again. The fact says when.",
      failed: "The same two facts, but this time they name no next attempt. The task never leaves this state.",
      skipped: "The tasks before it ended in a way that its rule does not run on. It had no attempt. The fact says which of the two it is.",
      cancelling: "An agent had the task when the run was cancelled, and is told to end it. The task keeps its slots until then.",
      cancelled: "The attempt is gone. A task without an attempt, so one that is `pending`, `ready` or in `retry_wait`, comes here at once.",
    } as Record<string, string>,
  },
  lines: {
    lease: {
      titles: ["The outage ends in time", "The outage is too long"],
      lanes: ["Leader", "Task", "Lease"],
      spans: [
        [["server-1", "nobody", "server-2"], [""], ["5 min"]],
        [["server-1", "nobody"], [""], ["5 min"]],
      ],
      moments: [
        ["renewed", "asks every 3 s", "renewed", "the lease would end"],
        ["renewed", "asks every 3 s", "the agent ends the task"],
      ],
      note: "Drawn to scale for the default lease of 5 minutes, renewed every 75 seconds. The lease counts from when the last answered renewal was sent.",
      alt: "Two time lines of a task with a lease of 5 minutes, renewed every 75 seconds. In the first, no server leads for two and a half minutes. The agent asks again every 3 seconds, and the new leader answers before the lease ends, so the task goes on. In the second, nobody leads for longer. The lease ends 5 minutes after the last answered renewal was sent, and the agent ends the task.",
    },
    slot: {
      titles: ["Nobody says that the worker is dead", "An operator confirms it"],
      lanes: ["Worker", "Slot"],
      spans: [
        [["", "dead"], ["held", "free"]],
        [["", "dead"], ["held", "free"]],
      ],
      moments: [
        ["last renewal", "it dies", "5 min: the lease ends", "60 s more: the slot is free"],
        ["last renewal", "it dies", "`agent-gone`: the slot is free"],
      ],
      note: "Drawn to scale for the default lease of 5 minutes. The leader cannot see that the worker is dead, only that it is silent.",
      alt: "Two time lines of a slot whose worker dies soon after its last renewal. In the first, the lease ends 5 minutes after that renewal, and the slot becomes free 60 seconds later. In the second, an operator runs agent-gone, and the slot is free at once.",
    },
    leader: {
      titles: [""],
      lanes: ["Leader", "Runs"],
      spans: [[["server-1", "server-2"], ["run", "run", "run", "run"]]],
      moments: [["06:00:00Z", "07:00:00Z", "08:00:00Z", "09:00:00Z"].map((time) => `\`2026-12-17\nT${time}\``)],
      note: "The run and the fact that its due time was handled are one batch. So `server-2` reads in the journal that 07:00 is done, and goes on with 08:00.",
      alt: "A time line with four due times, 06:00 to 09:00. server-1 leads for the first two and server-2 for the others. Each due time has one run, and its key is the due time, such as 2026-12-17T06:00:00Z.",
    },
    pause: {
      titles: [""],
      lanes: ["Schedule", "Runs"],
      spans: [[["on", "paused", "on"], ["run", "run", "none", "none", "run", "run"]]],
      moments: [["06:00", "07:00", "08:00", "09:00", "10:00", "11:00"]],
      note: "10:00 is the first due time after the resume. For 08:00 and 09:00 no run is made later, whatever `catch_up` says.",
      alt: "A time line with six due times, 06:00 to 11:00. The schedule is paused after 07:00 and resumed after 09:00. 06:00, 07:00, 10:00 and 11:00 have a run each. 08:00 and 09:00 have none.",
    },
  },
  graph: {
    param: "parameter",
    order: "order only",
    note: "A solid line carries a value into the parameter it names. The dashed line is `after`: `clean_up` waits for `publish` and gets nothing from it.",
    alt: "The graph of the flow revenue. The parameter day goes into extract. The output of extract goes into total as orders, together with the parameter rate. The output of total goes into publish as amount. clean_up runs after publish and gets no value from it.",
  },
  lost: {
    title: "This page is not here",
    text: "The address may have a typing error, or the page has moved.",
    home: "Go to the home page",
  },
};

const ru: typeof en = {
  motion: { label: "Анимация", full: "полная", reduced: "сокращенная" },
  states: {
    pending: "Ожидает",
    ready: "Готова",
    assigned: "Назначена",
    running: "Выполняется",
    retryWait: "Ждет повтора",
    succeeded: "Выполнена",
  },
  run: { none: "В очереди", running: "Выполняется", succeeded: "Завершен" },
  attempt: (n) => `попытка ${n}`,
  attemptFailed: (n) => `попытка ${n}: сбой`,
  returned: "вернула",
  journal: "Журнал",
  journalEmpty: "Фактов пока нет",
  steps: {
    play: "Показать",
    pause: "Пауза",
    again: "Показать снова",
    previous: "Предыдущий шаг",
    next: "Следующий шаг",
    step: "Шаг",
  },
  hero: {
    flow: "Поток",
    note: "Поток из примеров, показанный замедленно. Первая попытка задачи `flaky` нарочно завершается ошибкой.",
    leader: "Лидер",
    lease: (batch: number) => `аренда продлена, пакет ${batch}`,
    worker: "Воркер",
    idle: "ждет следующую попытку",
    alt: "Анимация: лидер пакетами записывает факты в журнал — ленту, которая уходит вдаль. Над ней воркер и поток chain, четыре задачи которого, double, flaky, slow и total, выполняются одна за другой. Каждый шаг сначала записывается в журнал как факты, и только после этого меняется состояние задачи и воркера. Первая попытка задачи flaky завершается ошибкой, после паузы вторая проходит успешно.",
  },
  pieces: {
    label: "Части системы и что между ними передается",
    hint: { title: "Кто с кем связан", text: "Наведите указатель на любую часть или выберите ее, чтобы увидеть, с чем она связана и что по этой связи идет." },
    names: {
      console: ["Консоль", "в браузере"],
      cli: ["Командная строка", "публикация, запуск"],
      leader: ["server-1", "лидер"],
      standbyA: ["server-2", "резервный"],
      standbyB: ["server-3", "резервный"],
      journal: ["Postgres", "журнал и аренда"],
      agent: ["Агент", "по одному на воркер"],
      storage: ["Объектное хранилище", "совместимое с S3"],
    },
    host: "Раннер",
    process: "попытка",
    wires: { browser: "gRPC-web", cli: "gRPC", stream: "gRPC", facts: "факты", publish: "исходники, код", read: "логи, исходники", values: "значения, логи" },
    captions: {
      console: {
        title: "Консоль",
        text: "Браузер общается с одним сервером по gRPC-web, и подойдет любой. Запуски и задачи берутся из журнала, который сворачивает каждый сервер, логи и исходный код — из объектного хранилища. Запуск и отмену резервный узел передает лидеру.",
      },
      cli: {
        title: "Командная строка",
        text: "Публикует потоки, запускает их и отменяет запуски. Работает по gRPC; изменения принимает только лидер. При публикации исходный код задач, а с ним и упакованный код сначала попадают в объектное хранилище.",
      },
      leader: {
        title: "Лидер",
        text: "Единственный сервер, который принимает решения. Он пишет их в Postgres пакетами и отправляет сообщение только после того, как факты, на которых оно основано, зафиксированы. Ваш код на нем не выполняется.",
      },
      standby: {
        title: "Резервные узлы",
        text: "Читают каждый новый факт и сворачивают его в то же состояние, что и у лидера. Отвечают на запросы чтения и запрашивают аренду на случай, если она истекла.",
      },
      journal: {
        title: "Postgres",
        text: "Хранит факты (одну пронумерованную последовательность) и аренду: строку, в которой записано, какой сервер сейчас лидер и в какой эпохе. О каждом пакете резервные узлы получают уведомление после его фиксации.",
      },
      agent: {
        title: "Агент",
        text: "Один процесс на каждом воркере. Он держит с лидером одно потоковое соединение gRPC и по нему получает работу. Раннер рядом с ним создает отдельный процесс для каждой попытки. И раннер, и эти процессы общаются с агентом через Unix-сокет строками JSON.",
      },
      storage: {
        title: "Объектное хранилище",
        text: "Здесь лежат значения, переданные по ссылке, вывод задач, опубликованный исходный код и упакованный код. Процесс задачи пишет и читает значения через URL, которые агент подписывает на 15 минут. Логи отправляет агент. Серверы читают логи и исходный код для консоли.",
      },
    },
  },
  life: {
    label: "Жизнь одного запуска по шагам",
    trigger: ["Запрос", "от человека"],
    leader: "Лидер",
    folded: "запуск, свернутый из журнала",
    agent: "Агент",
    host: "Раннер",
    process: {
      none: "процесса нет",
      ready: "создан, ждет старта",
      running: "функция работает",
      done: "ответ отдан",
    },
    messages: {
      trigger: "Trigger",
      reply: "идентификатор",
      commit: "фиксация",
      assign: "Assign",
      accepted: "Accepted",
      start: "Start",
      result: "Result",
      settled: "Settled",
    },
    captions: [
      {
        title: "Приходит запрос на запуск",
        text: "Человек запускает поток `orders`. Запрос попадает к лидеру: решения принимает только он. В журнале пока ничего нет. (Если подошло время по расписанию, лидер создает запуск сам, точно так же.)",
      },
      {
        title: "Лидер решает и фиксирует",
        text: "В журнал одним пакетом ложатся четыре факта: запуск создан, запуск начат, первая задача готова, и она назначена агенту, у которого есть место. Пакет — это одна транзакция. Она пройдет, только если аренда все еще у этого лидера.",
      },
      {
        title: "Сообщения уходят только после фиксации",
        text: "Теперь тот, кто запускал, узнает идентификатор запуска, а агент получает `Assign`. Такой порядок — инвариант: никто не узнает о решении, которого нет в журнале.",
      },
      {
        title: "Агент готовит процесс",
        text: "Раннер создает для этой попытки отдельный процесс, и тот находит функцию задачи, но еще не вызывает ее. Агент отвечает `Accepted`.",
      },
      {
        title: "Старт сначала записан, потом разрешен",
        text: "Лидер фиксирует `TaskRunning` и только затем отправляет `Start`. Поэтому функция задачи никогда не работает без записи об этом в журнале.",
      },
      {
        title: "Функция работает",
        text: "Агент делает отметку о попытке у себя на диске и дает процессу старт. Пока функция работает, агент продлевает аренду попытки. Эта задача возвращает таблицу: процесс пишет ее в объектное хранилище.",
      },
      {
        title: "Результат возвращается",
        text: "Агент сохраняет результат на диск и отправляет его, пока лидер не ответит `Settled`. Один пакет фиксирует и успех задачи, и то, что следующая готова и назначена. От таблицы в журнал попадает только ссылка.",
      },
      {
        title: "Следующая задача идет тем же путем",
        text: "Задача `order_total` назначена, принята, записана как выполняющаяся и запущена. Таблицу она читает из объектного хранилища по полученной ссылке.",
      },
      {
        title: "Запуск завершен",
        text: "Последний результат и конец запуска — один пакет. Весь запуск описан одиннадцатью фактами, и любой, кто свернет их по порядку, получит то же состояние.",
      },
    ],
  },
  failover: {
    label: "Что происходит, когда лидер падает, по шагам",
    agent: "Агент",
    roles: { leads: "Лидер", standby: "Резервный", silent: "Молчит", taking: "Берет аренду", refused: "Отказ в записи" },
    epoch: "эпоха",
    holder: "держит",
    lease: "Аренда",
    held: "продлевается каждым пакетом",
    over: "истекла",
    messages: { write: "эпоха 7", ask: "эпоха 8", up: "Up", result: "Result", facts: "факты" },
    captions: [
      {
        title: "Лидер один",
        text: "Аренда — это одна строка в Postgres. Сейчас она у `server-1`, эпоха 7. Каждый его пакет называет эту эпоху и продлевает аренду на 5 секунд. Резервные узлы сворачивают те же факты.",
      },
      {
        title: "Лидер замолчал",
        text: "Аренду никто не продлевает, и она истекает. Новых решений в это время нет. Задача продолжает работать: у ее попытки своя аренда, 5 минут, если в потоке не указано другое.",
      },
      {
        title: "Аренду берет резервный узел",
        text: "Резервные узлы запрашивают аренду каждые 100 мс. Ее получает `server-2`, эпоха становится 8. Меняется только строка аренды: факта о смене лидера в журнале нет.",
      },
      {
        title: "Он дочитывает журнал до конца",
        text: "Прежде чем что-либо решать, `server-2` сворачивает все факты до последнего. Поэтому он знает все, что успел записать прежний лидер. Агент подключается к нему и сообщает, какие попытки у него на руках.",
      },
      {
        title: "Прежнему лидеру отказано",
        text: "`server-1` просыпается и пытается писать в эпохе 7. В строке аренды уже 8, и запись не проходит. Он отбрасывает свое состояние и строит его заново по журналу, прежде чем стать резервным узлом.",
      },
      {
        title: "Задача завершается один раз",
        text: "Агент отдает результат `server-2`, тот записывает его и назначает следующую задачу. Попытка была одна, и результат принят один.",
      },
    ],
  },
  moves: { reads: "В журнал ничего не добавляется." },
  kills: {
    title: "От аварийного завершения лидера до новой аренды, 100 раз",
    lease: "срок аренды, 5 с",
    seconds: "с",
    alt: "Точечный график: каждое из 100 принудительных завершений лидера — точка. Все лежат между 4,95 и 5,11 секунды, половина — не выше 5,025 секунды.",
  },
  reference: {
    writer: "таблица со строками",
    storage: "Объектное хранилище",
    fact: "В журнале",
    fields: ["адрес", "версия", "размер", "контрольная сумма", "схема"],
    alt: "Задача extract_orders пишет таблицу в объектное хранилище. Факт TaskSucceeded хранит только ссылку на нее: адрес, версию, размер, контрольную сумму и схему.",
  },
  why: {
    // The console itself speaks English only.
    rows: en.why.rows,
    alt: "Три ожидающие задачи так, как их показывает консоль: у каждой указана причина. Интерфейс консоли на английском.",
  },
  start: {
    label: "Три шага до старта, один за другим",
    ready: "процесс создан и ждет",
    record: "пишет запись на свой диск",
    running: "функция работает",
    captions: [
      {
        title: "Назначена",
        text: "Лидер фиксирует `TaskAssigned` и только затем отправляет `Assign`. Для попытки создается и готовится отдельный процесс; функцию задачи он не вызывает. После этого агент отвечает `Accepted`.",
      },
      {
        title: "Принята",
        text: "Лидер фиксирует `TaskRunning` и только затем отправляет `Start`. Если за 10 секунд агент не ответил, вместо этого записывается `AssignmentAbandoned`, и задача снова готова.",
      },
      {
        title: "Запущена",
        text: "Сначала агент пишет запись о попытке на свой диск и только потом дает процессу старт. После перезапуска он найдет эту запись и узнает, что успел запустить.",
      },
    ],
  },
  value: {
    label: "Значение по ссылке: от одного воркера к другому, по шагам",
    workers: ["воркер 1", "воркер 2"],
    knows: "собрал ссылку",
    doing: {
      none: "процесса нет",
      ready: "создан, ждет",
      writes: "пишет временный файл",
      asked: "URL на 15 минут",
      wrote: "ответ отдан",
      reads: "нужны данные",
      read: "читает строки",
    },
    empty: "пока пусто",
    stored: "одна версия",
    reference: "В факте лежит ссылка:",
    messages: { schema: "имя, схема", answer: "версия, размер", rows: "строки" },
    captions: [
      {
        title: "Функция вернула значение",
        text: "Раннер сверяет каждую строку с объявленным типом и пишет ее во временный файл на воркере. Генератор никогда не попадает в память целиком.",
      },
      {
        title: "Задача спрашивает, куда писать",
        text: "Агент подписывает URL для одного этого объекта, на 15 минут. Задача получает URL, а не секрет хранилища.",
      },
      {
        title: "Задача отправляет данные",
        text: "Строки идут прямо в объектное хранилище. Затем задача называет имя и схему результата. Где лежит объект и какого он размера, она не сообщает.",
      },
      {
        title: "Агент сам спрашивает хранилище",
        text: "Он не верит задаче на слово. Из ответа хранилища он собирает ссылку: адрес, версию, размер и контрольную сумму. Если объекта нет, попытка завершается ошибкой.",
      },
      {
        title: "Лидер записывает ссылку",
        text: "В `TaskSucceeded` лежит ссылка и ни одной строки таблицы. Тем же пакетом следующая задача становится готовой и назначается, и ссылка уходит на другой воркер вместе с назначением.",
      },
      {
        title: "Читатель получает ту самую версию",
        text: "После старта задача просит URL у своего агента. В URL указана записанная версия, поэтому более поздняя запись по тому же ключу не изменит прочитанное.",
      },
    ],
  },
  batch: {
    label: "От решения до сообщения, по шагам",
    client: "Клиент",
    phases: { open: "открытый пакет", writing: "записывается", committed: "зафиксирован", sent: "зафиксирован" },
    none: "пакета пока нет",
    held: { open: "ждут фиксации", writing: "ждут фиксации", committed: "можно отправлять", sent: "отправлены" },
    captions: [
      {
        title: "Решения собираются в пакет",
        text: "За 10 миллисекунд пришли запрос на запуск и результат. Шесть фактов о них ждут в одном открытом пакете, а с ними и то, что можно сообщить только потом: идентификатор запуска, `Assign` и `Settled`.",
      },
      {
        title: "Одна транзакция",
        text: "Пакет записывается целиком или никак, и только пока в строке аренды стоит эпоха этого лидера. Следующее решение тем временем попадает в следующий пакет.",
      },
      {
        title: "Только теперь уходят сообщения",
        text: "Клиент узнает идентификатор запуска, агент получает свои сообщения в порядке решений. `Start` остается на месте: его факт еще не зафиксирован.",
      },
      {
        title: "За ним следующий пакет",
        text: "`TaskRunning` зафиксирован, и уходит `Start`. Если защита от прежнего лидера отклоняет пакет, ничего из того, что его ждало, не отправится, а лидер сложит полномочия.",
      },
    ],
  },
  limits: {
    limit: "Лимит",
    held: "занято 3 из 4",
    queue: "Готовые задачи, дольше всех ждущая — первая",
    needs: ["нужно 3", "нужно 1", "без лимита"],
    reasons: [
      ...en.limits.reasons.slice(0, 2),
      "Уходит агенту, у которого есть место.",
    ],
    note: "Одно место свободно, и `small_query` в него поместилась бы. Но `big_query` ждет дольше, и ей нужно три. Поэтому место придержано для нее: иначе легкие задачи обходили бы ее бесконечно.",
    alt: "У лимита warehouse 4 места, 3 из них заняты. Три готовые задачи, первой стоит та, что ждет дольше всех. big_query нужно 3 места, на два больше, чем свободно, и она ждет. small_query нужно 1, и она поместилась бы, но свободное место придержано для big_query, поэтому она тоже ждет. send_mail не использует лимит и назначена агенту.",
  },
  taskStates: {
    label: "Состояния задачи и факты, которые к ним ведут",
    cancel: "Если запуск отменен",
    from: "из",
    hint: { title: "Каждая смена состояния — это факт", text: "Наведите указатель на состояние или выберите его, чтобы увидеть, какие факты к нему ведут и откуда." },
    told: {
      pending: "Здесь начинают все задачи запуска, как только он начат. Задача ждет тех, что стоят перед ней.",
      ready: "Предыдущие задачи завершились так, как требует ее правило, или закончилось ожидание повтора. `AssignmentAbandoned` возвращает задачу сюда, если назначение не дошло до старта: например, агент не принял ее вовремя или его больше нет.",
      assigned: "Лидер выбрал агента, и задача занимает свои места. В факте записан номер попытки.",
      running: "Агент принял задачу. Команду на старт он получит только после фиксации этого факта.",
      succeeded: "Принят один результат, и это состояние окончательное. Обычно задача приходит сюда из `running`. Попытка под подозрением может привести ее и из `retry_wait` или `ready`, пока не назначена новая.",
      retry_wait: "Попытка завершилась ошибкой или молчала дольше аренды и запаса, но задаче можно попробовать еще раз. Когда именно, сказано в факте.",
      failed: "Те же два факта, но следующей попытки в них уже нет. Это состояние окончательное.",
      skipped: "Предыдущие задачи завершились так, что по своему правилу эта не выполняется. Попыток у нее не было. Какое из двух состояний наступило, сказано в факте.",
      cancelling: "Когда запуск отменили, задача была у агента, и ему велено ее завершить. До этого она держит свои места.",
      cancelled: "Попытки больше нет. Задача без попытки, то есть в `pending`, `ready` или `retry_wait`, попадает сюда сразу.",
    },
  },
  lines: {
    lease: {
      titles: ["Лидер появился вовремя", "Лидера не было слишком долго"],
      lanes: ["Лидер", "Задача", "Аренда"],
      spans: [
        [["server-1", "никого", "server-2"], [""], ["5 мин"]],
        [["server-1", "никого"], [""], ["5 мин"]],
      ],
      moments: [
        ["продлена", "запрос каждые 3 с", "продлена", "аренда кончилась бы"],
        ["продлена", "запрос каждые 3 с", "агент завершает задачу"],
      ],
      note: "В масштабе, для аренды по умолчанию: 5 минут, продление каждые 75 секунд. Срок считается с отправки последнего продления, на которое пришел ответ.",
      alt: "Две временные шкалы задачи с арендой 5 минут, которая продлевается каждые 75 секунд. На первой лидера нет две с половиной минуты. Агент повторяет запрос каждые 3 секунды, новый лидер отвечает до конца аренды, и задача продолжается. На второй лидера нет дольше. Аренда кончается через 5 минут после отправки последнего продления, на которое пришел ответ, и агент завершает задачу.",
    },
    slot: {
      titles: ["Никто не сообщил, что воркера больше нет", "Оператор это подтвердил"],
      lanes: ["Воркер", "Место"],
      spans: [
        [["", "не работает"], ["занято", "свободно"]],
        [["", "не работает"], ["занято", "свободно"]],
      ],
      moments: [
        ["последнее продление", "воркер упал", "5 мин: конец аренды", "еще 60 с: место свободно"],
        ["последнее продление", "воркер упал", "`agent-gone`: место свободно"],
      ],
      note: "В масштабе, для аренды по умолчанию: 5 минут. Лидер видит не то, что воркер упал, а только то, что он молчит.",
      alt: "Две временные шкалы места, когда воркер упал вскоре после последнего продления. На первой аренда кончается через 5 минут после этого продления, а место освобождается еще через 60 секунд. На второй оператор выполняет agent-gone, и место освобождается сразу.",
    },
    leader: {
      titles: [""],
      lanes: ["Лидер", "Запуски"],
      spans: [[["server-1", "server-2"], ["запуск", "запуск", "запуск", "запуск"]]],
      moments: en.lines.leader.moments,
      note: "Запуск и факт о том, что его время обработано, — это один пакет. Поэтому `server-2` видит в журнале, что 07:00 уже позади, и продолжает с 08:00.",
      alt: "Временная шкала: четыре срока по расписанию, с 06:00 до 09:00. На первых двух лидер server-1, дальше server-2. На каждый срок приходится один запуск, и его ключ — это само время, например 2026-12-17T06:00:00Z.",
    },
    pause: {
      titles: [""],
      lanes: ["Расписание", "Запуски"],
      spans: [[["работает", "пауза", "работает"], ["запуск", "запуск", "нет", "нет", "запуск", "запуск"]]],
      moments: en.lines.pause.moments,
      note: "10:00 — первый срок после возобновления. За 08:00 и 09:00 запусков не будет и позже, что бы ни стояло в `catch_up`.",
      alt: "Временная шкала: шесть сроков по расписанию, с 06:00 до 11:00. После 07:00 расписание поставлено на паузу, после 09:00 возобновлено. У сроков 06:00, 07:00, 10:00 и 11:00 по одному запуску, у 08:00 и 09:00 запусков нет.",
    },
  },
  graph: {
    param: "параметр",
    order: "только порядок",
    note: "По сплошной линии значение идет в тот параметр, который на ней назван. Штриховая линия — это `after`: `clean_up` ждет `publish` и ничего от нее не получает.",
    alt: "Граф потока revenue. Параметр day идет в extract. Результат extract идет в total как orders, туда же идет параметр rate. Результат total идет в publish как amount. clean_up выполняется после publish и значения от нее не получает.",
  },
  lost: {
    title: "Такой страницы нет",
    text: "Возможно, в адресе опечатка или страницу перенесли.",
    home: "На главную",
  },
};

export const words = { en, ru };
