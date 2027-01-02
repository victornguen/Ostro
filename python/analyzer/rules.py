"""What the analyzer knows about Airflow. Data only: no DAG, team or company names."""

# Importing these reaches the metadata database or the Airflow server: rewritten by hand.
MANUAL_MODULES = {
    "airflow.settings": "direct access to the Airflow metadata database",
    "airflow.utils.session": "direct access to the Airflow metadata database",
    "airflow.utils.db": "direct access to the Airflow metadata database",
    "airflow.models.dagbag": "loads DAGs through Airflow internals",
    "airflow.models.serialized_dag": "reads Airflow internal tables",
    "airflow.models.taskinstance": "reads Airflow internal tables",
    "airflow.models.dagrun": "reads Airflow internal tables",
    "airflow.models.log": "reads Airflow internal tables",
    "airflow.models.pool": "reads Airflow internal tables",
    "airflow.plugins_manager": "custom plugin",
    "airflow.policies": "cluster policy",
    "airflow.www": "Airflow UI internals",
    "airflow.jobs": "Airflow scheduler internals",
    "airflow.api": "Airflow server internals",
    "airflow.api_fastapi": "Airflow server internals",
    "airflow.executors": "Airflow scheduler internals",
    "airflow.serialization": "Airflow scheduler internals",
    "airflow.operators.subdag": "SubDagOperator does not exist in Airflow 3",
}
MANUAL_NAMES = {
    f"airflow.models.{name}": "reads Airflow internal tables"
    for name in (
        "DagBag",
        "DagRun",
        "TaskInstance",
        "DagModel",
        "Pool",
        "Log",
        "Session",
        "SlaMiss",
        "XCom",
    )
} | {
    f"airflow.{module}.apply_defaults": "removed in Airflow 3; delete the import and the decorator"
    for module in ("utils", "utils.decorators")
}

# Airflow features this system does not have, by the module or name that brings them in.
UNCOVERED = {
    "airflow.sdk.LoopDecision": "task loops",
    "airflow.sdk.DeadlineAlert": "deadline alerts",
    "airflow.sdk.DeadlineReference": "deadline alerts",
    "airflow.sdk.PartitionedAssetTimetable": "partitioned assets",
    "airflow.sdk.CronPartitionTimetable": "partitioned assets",
    "airflow.sdk.AssetWatcher": "asset watchers",
    "airflow.sdk.asset": "assets made by a decorator",
    "airflow.sdk.definitions.asset.decorators": "assets made by a decorator",
    "airflow.providers.standard.operators.hitl": "human-in-the-loop tasks",
    "airflow.providers.standard.sensors.asset": "asset sensors",
}

# Arguments that are counted by name; SUPPORT says what the system has for each.
SCHEDULE_ARGUMENTS = ("schedule", "schedule_interval", "timetable")
UNBUILT_DAG_ARGUMENTS = (
    "dagrun_timeout",
    "fail_fast",
    "deadline",
    "max_consecutive_failed_dag_runs",
    "is_paused_upon_creation",
    "on_success_callback",
    "on_failure_callback",
)
# Of these, only None means no limit: 0 is a limit.
LIMIT_ARGUMENTS = ("max_active_tis_per_dag", "max_active_tis_per_dagrun")
UNBUILT_TASK_ARGUMENTS = (
    "depends_on_past",
    "wait_for_downstream",
    "max_active_tis_per_dag",
    "max_active_tis_per_dagrun",
    "outlets",
    "inlets",
    "executor_config",
    "run_as_user",
    "external_task_group_id",
    "sla",
)

# Modules of Airflow that the analyzer knows; importing another is reported as unknown.
KNOWN_MODULES = (
    "airflow.sdk",
    "airflow.providers",
    "airflow.decorators",
    "airflow.operators",
    "airflow.sensors",
    "airflow.hooks",
    "airflow.models.dag",
    "airflow.models.baseoperator",
    "airflow.models.param",
    "airflow.models.variable",
    "airflow.models.connection",
    "airflow.models.xcom_arg",
    "airflow.utils.task_group",
    "airflow.utils.trigger_rule",
    "airflow.utils.edgemodifier",
    "airflow.utils.weekday",
    "airflow.utils.timezone",
    "airflow.utils.state",
    "airflow.utils.types",
    "airflow.utils.dates",
    "airflow.utils.helpers",
    "airflow.utils.email",
    "airflow.utils.context",
    "airflow.utils.log",
    "airflow.utils.strings",
    "airflow.utils.decorators",
    "airflow.utils.json",
    "airflow.utils.yaml",
    "airflow.utils.file",
    "airflow.utils.module_loading",
    "airflow.utils.xcom",
    "airflow.stats",
    "airflow.version",
    "airflow.kubernetes.secret",
    "airflow.timetables",
    "airflow.datasets",
    "airflow.assets",
    "airflow.exceptions",
    "airflow.configuration",
    "airflow.macros",
    "airflow.triggers",
    "airflow.task",
    "airflow.notifications",
    "airflow.io",
)
KNOWN_NAMES = {
    "airflow.DAG",
    "airflow.Dataset",
    "airflow.Asset",
    "airflow.XComArg",
    "airflow.models.DAG",
    "airflow.models.BaseOperator",
    "airflow.models.Variable",
    "airflow.models.Connection",
    "airflow.models.Param",
    "airflow.models.BaseOperatorLink",
    "airflow.models",
    "airflow.models.XComArg",
    "airflow.models.ParamsDict",
    "airflow.AirflowException",
    "airflow.version",
    "airflow.__version__",
}

# DAG arguments that Airflow 3 removed.
REMOVED_DAG_ARGUMENTS = ("schedule_interval", "timetable")

DAG_CLASSES = {
    "airflow.DAG",
    "airflow.sdk.DAG",
    "airflow.models.DAG",
    "airflow.models.dag.DAG",
    "airflow.sdk.definitions.dag.DAG",
}
DAG_DECORATORS = {"airflow.sdk.dag", "airflow.decorators.dag", "airflow.sdk.definitions.dag.dag"}
TASK_DECORATORS = {"airflow.sdk.task", "airflow.decorators.task"}
OTHER_DECORATORS = {
    "airflow.sdk.setup",
    "airflow.sdk.teardown",
    "airflow.decorators.setup",
    "airflow.decorators.teardown",
}
GROUP_DECORATORS = {"airflow.sdk.task_group", "airflow.decorators.task_group"}
# A class whose name ends like this is an operator or a sensor.
OPERATOR_SUFFIXES = ("Operator", "Sensor", "OperatorAsync", "SensorAsync")
OPERATOR_BASES = (
    "airflow.sdk.BaseOperator",
    "airflow.sdk.BaseSensorOperator",
    "airflow.models.BaseOperator",
    "airflow.models.baseoperator.BaseOperator",
    "airflow.sdk.bases.operator.BaseOperator",
    "airflow.sdk.bases.sensor.BaseSensorOperator",
    "airflow.sensors.base.BaseSensorOperator",
)

# Calls on a task or operator that wrap it without creating another one: `Operator.partial(...)`,
# `task.override(...)`. The two that map over inputs make it a mapped task.
CHAIN_METHODS = frozenset(
    {"partial", "expand", "expand_kwargs", "override", "as_setup", "as_teardown"}
)
MAPPING_METHODS = frozenset({"expand", "expand_kwargs"})
# Arguments that turn `task.loop(...)` into a task loop.
TASK_LOOP_ARGUMENTS = frozenset({"max_iterations", "until"})

# Schedules that are a plain interval, not a timetable.
TIMEDELTA_PREFIXES = ("datetime.timedelta", "dateutil.relativedelta", "pendulum.duration")
# Classes whose call builds an asset or an asset expression (`Model` subclasses `Asset`).
ASSET_CLASSES = frozenset(
    {"Asset", "Dataset", "AssetAlias", "DatasetAlias", "AssetAll", "AssetAny", "Model"}
)

# The enum that gives the rules a name, under every name Airflow 3 lets it be imported by.
TRIGGER_RULE_CLASSES = {
    "airflow.sdk.TriggerRule",
    "airflow.task.trigger_rule.TriggerRule",
    "airflow.utils.trigger_rule.TriggerRule",
    "airflow.providers.common.compat.sdk.TriggerRule",
}
TRIGGER_RULES = {
    "all_success",
    "all_failed",
    "all_done",
    "all_done_min_one_success",
    "all_done_setup_success",
    "all_skipped",
    "one_success",
    "one_failed",
    "one_done",
    "none_failed",
    "none_failed_min_one_success",
    "none_skipped",
    "always",
}
CALLBACKS = (
    "on_success_callback",
    "on_failure_callback",
    "on_retry_callback",
    "on_execute_callback",
    "on_skipped_callback",
    "sla_miss_callback",
    "deadline",
)

# Names that trigger rules had before Airflow 2.4 or so.
OLD_TRIGGER_RULES = {"none_failed_or_skipped": "none_failed_min_one_success", "dummy": "always"}

# Calls that make the graph depend on something outside the file when they run at parse time.
# A trailing "." means "anything below this prefix".
INPUT_CALLS = {
    "airflow.sdk.Variable.": "Airflow Variable",
    "airflow.models.Variable.": "Airflow Variable",
    "airflow.models.variable.Variable.": "Airflow Variable",
    "airflow.sdk.Connection.": "Airflow Connection",
    "airflow.models.Connection.": "Airflow Connection",
    "airflow.sdk.BaseHook.": "Airflow Connection",
    "airflow.hooks.base.BaseHook.": "Airflow Connection",
    "open": "file",
    "os.environ": "environment variable",
    "os.getenv": "environment variable",
    "os.listdir": "directory listing",
    "os.scandir": "directory listing",
    "os.walk": "directory listing",
    "glob.": "directory listing",
    "requests.": "HTTP request",
    "httpx.": "HTTP request",
    "urllib.request.": "HTTP request",
    "sqlalchemy.": "database query",
    "psycopg2.": "database query",
    "psycopg.": "database query",
    "pymysql.": "database query",
    "boto3.": "cloud API",
    "datetime.datetime.now": "current time",
    "datetime.datetime.utcnow": "current time",
    "datetime.datetime.today": "current time",
    "datetime.date.today": "current time",
    "time.time": "current time",
    "time.time_ns": "current time",
    "time.monotonic": "current time",
    "time.monotonic_ns": "current time",
    "time.perf_counter": "current time",
    "time.perf_counter_ns": "current time",
    "time.process_time": "current time",
    "time.process_time_ns": "current time",
    "time.thread_time": "current time",
    "time.thread_time_ns": "current time",
    "time.clock_gettime": "current time",
    "time.clock_gettime_ns": "current time",
    "pendulum.now": "current time",
    "pendulum.today": "current time",
    "airflow.utils.dates.days_ago": "current time",
    "airflow.utils.timezone.utcnow": "current time",
    "random.": "random value",
    "uuid.uuid1": "random value",
    "uuid.uuid4": "random value",
    "subprocess.": "external command",
    "os.system": "external command",
    "os.popen": "external command",
}
# Functions that read the clock unless they are given the time to use: name -> number of arguments
# that give it.
CLOCK_UNLESS_GIVEN = {
    "time.localtime": 1,
    "time.gmtime": 1,
    "time.ctime": 1,
    "time.asctime": 1,
    "time.strftime": 2,
}
# Method names that read data whatever object they are called on (hooks, pathlib).
INPUT_METHODS = {
    "get_records": "database query",
    "get_first": "database query",
    "get_pandas_df": "database query",
    "get_df": "database query",
    "get_conn": "database query",
    "read_text": "file",
    "read_bytes": "file",
    "iterdir": "directory listing",
    "rglob": "directory listing",
}
DYNAMIC_CODE = {
    "exec",
    "eval",
    "compile",
    "__import__",
    "importlib.import_module",
    "airflow.utils.module_loading.import_string",
    "setattr",
}

# Third-party calls at parse time that do no I/O and cannot change the graph by themselves.
PURE_PREFIXES = (
    "pendulum.",
    "dateutil.",
    "croniter.",
    "kubernetes.client.",
    "jinja2.",
    "attr.",
    "attrs.",
    "pydantic.",
    "typing_extensions.",
    "packaging.",
    "pytz.",
    "cron_descriptor.",
)

# --- counting what a DAG uses

# Groups of provider packages: airflow.providers.common.sql is a package, while
# airflow.providers.amazon.aws is a module of one. A list from memory of Airflow's providers.
PROVIDER_NAMESPACES = frozenset(
    {"apache", "atlassian", "cncf", "common", "dbt", "ibm", "microsoft"}
)
# Where operators and hooks lived before they moved into provider packages.
OLD_OPERATOR_MODULES = (
    "airflow.operators.",
    "airflow.sensors.",
    "airflow.hooks.",
    "airflow.contrib.",
)
HOOKS_WITHOUT_CONNECTION = frozenset({"SubprocessHook"})
# Hooks whose first positional argument was a connection id in every release that was read: Airflow
# 1.8.2 to 2.5.0 and each provider's first and latest with some between. Of any other hook it is not
# printed, since it may be a secret: `SlackHook` long took its token there.
HOOKS_WITH_ID_FIRST = frozenset(
    {
        "AwsBaseHook",
        "DockerHook",
        "FSHook",
        "FTPHook",
        "GCSHook",
        "HiveServer2Hook",
        "ImapHook",
        "JdbcHook",
        "MongoHook",
        "MsSqlHook",
        "MySqlHook",
        "OdbcHook",
        "OracleHook",
        "PostgresHook",
        "RedisHook",
        "RedshiftSQLHook",
        "S3Hook",
        "SFTPHook",
        "SSHHook",
        "SmtpHook",
        "SnowflakeHook",
        "SqliteHook",
        "TrinoHook",
        "VerticaHook",
        "WasbHook",
    }
)
# Every other operator and sensor of a provider takes a connection, its default one when none is
# named. The names are from memory: most providers are not installed here.
PROVIDERS_WITHOUT_CONNECTION = frozenset(
    {"airflow.providers.standard", "airflow.providers.common.compat"}
)
STANDARD_WITH_CONNECTION = frozenset({"FileSensor"})  # `fs_default`, when none is named
OPERATORS_WITHOUT_CONNECTION = frozenset(
    {"KubernetesPodOperator", "KubernetesJobOperator", "DockerOperator", "DockerSwarmOperator"}
)
# Classes of the standard provider, to know them also under the import paths they had before.
STANDARD_CLASSES = frozenset(
    {
        "BashOperator",
        "BashSensor",
        "BranchDateTimeOperator",
        "BranchDayOfWeekOperator",
        "BranchExternalPythonOperator",
        "BranchPythonOperator",
        "BranchPythonVirtualenvOperator",
        "DateTimeSensor",
        "DateTimeSensorAsync",
        "DayOfWeekSensor",
        "DummyOperator",
        "EmptyOperator",
        "ExternalPythonOperator",
        "ExternalTaskMarker",
        "ExternalTaskSensor",
        "FileSensor",
        "LatestOnlyOperator",
        "PythonOperator",
        "PythonSensor",
        "PythonVirtualenvOperator",
        "ShortCircuitOperator",
        "SubDagOperator",
        "TimeDeltaSensor",
        "TimeDeltaSensorAsync",
        "TimeSensor",
        "TimeSensorAsync",
        "TriggerDagRunOperator",
    }
)
OLD_PATH = "(old import paths)"  # stands for the package of a class that is in none of the above
# Methods whose first argument is a connection id.
CONNECTION_METHODS = frozenset({"get_connection", "get_hook", "get_connection_from_secrets"})
# Methods of a DAG or a task instance that take the id of a task and make none.
METHODS_WITH_TASK_ID = frozenset(
    {"get_task", "has_task", "get_task_instance", "xcom_pull", "xcom_push", "partial_subset"}
)
TEMPLATE_FUNCTIONS = ("user_defined_macros", "user_defined_filters")  # dicts of functions
# Arguments that are given a function: how their names end.
CODE_ARGUMENTS = ("_callable", "_callback", "_fn", "_func", "_function", "_execute")
# Methods and decorators that make a task a setup or a teardown.
SETUP_METHODS = {"as_setup": "setup", "as_teardown": "teardown"}
# Operators and decorators that steer the graph, by the name of the Airflow class or decorator.
CONTROL_CLASSES = {
    "ShortCircuitOperator": "short circuit",
    "@task.short_circuit": "short circuit",
    "@task.run_if": "short circuit",
    "@task.skip_if": "short circuit",
    "LatestOnlyOperator": "latest only",
    "TriggerDagRunOperator": "TriggerDagRunOperator",
    "SubDagOperator": "TriggerDagRunOperator",
    "ExternalTaskSensor": "ExternalTaskSensor",
    "ExternalTaskMarker": "ExternalTaskMarker",
}
BRANCH_MARKS = ("Branch", "@task.branch")  # part of the name of a class or a decorator
# Words inside {{ ... }} that are not names.
JINJA_WORDS = frozenset(
    {"and", "or", "not", "in", "is", "if", "else", "true", "false", "none", "True", "False", "None"}
)

# Arguments of `relativedelta` and `pendulum.duration` that follow the calendar.
CALENDAR_ARGUMENTS = frozenset(
    {"years", "months", "year", "month", "day", "weekday", "hour", "minute", "second"}
)
# What tells a task the time of its run, in a template or in its context.
RUN_TIME_NAMES = (
    "ds",
    "ds_nodash",
    "ts",
    "ts_nodash",
    "ts_nodash_with_tz",
    "logical_date",
    "execution_date",
    "data_interval_start",
    "data_interval_end",
    "next_ds",
    "prev_ds",
    "yesterday_ds",
    "tomorrow_ds",
    "next_ds_nodash",
    "prev_ds_nodash",
    "yesterday_ds_nodash",
    "tomorrow_ds_nodash",
    "next_execution_date",
    "prev_execution_date",
    "prev_execution_date_success",
    "prev_data_interval_start_success",
    "prev_data_interval_end_success",
    "prev_start_date_success",
    "prev_end_date_success",
)
# Read from a context: what is counted beside the time of the run.
CONTEXT_NAMES = ("dag_run", "run_id")

# --- what this system has
#
# The facts are from `python/ostro` and `website/internals/not-built.md`; what `any_failed` waits
# for is from `website/reference/sdk.md`. A row is
# (feature, counted values, what a DAG needs, status, what this system has).
# A row that names the counted value applies, else the row with "*"; "@task.*" stands for a task
# decorator without a row of its own; `{}` in a need is the value (for a class, its package).
# A need of None counts nothing: another row counts it, or nothing can be said.
BUILT, PARTLY, MISSING = "built", "partly", "missing"
NO_BRANCH = "no branch blocks"
NO_ASSETS = "no assets"
NO_OTHER_FLOW = "no dependency between flows"
NO_DEADLINES = "no deadlines"
# What there is for the connections of Airflow: to change the row, change this line.
CONNECTIONS = (PARTLY, "`connection()` reads Airflow's own text of one; no hooks")
OWN_SCHEDULES = "cron, daily and every only"
NO_OPERATORS = "no operator library: a task calls the library itself"
RUN_TIME = "the run's time"
PARTITION_ONLY = (
    "`context().partition` is the due time of a scheduled run; there is no data interval"
)
OTHER_CONTEXT = "other run context"
CONTEXT_HAS = "`context()` has the attempt, an idempotency key, the partition and the parameters"

SUPPORT: tuple[tuple[str, tuple[str, ...], str | None, str, str], ...] = (
    (
        "operators",
        ("@task", "PythonOperator", "EmptyOperator", "DummyOperator"),
        "Python tasks",
        BUILT,
        "`@task`",
    ),
    (
        "operators",
        ("BashOperator", "@task.bash"),
        "shell commands",
        PARTLY,
        "a command task runs a listed program without a shell: a shell line becomes a script",
    ),
    (
        "operators",
        (
            "PythonVirtualenvOperator",
            "ExternalPythonOperator",
            "BranchPythonVirtualenvOperator",
            "BranchExternalPythonOperator",
            "@task.virtualenv",
            "@task.external_python",
            "@task.branch_virtualenv",
            "@task.branch_external_python",
        ),
        "a Python environment of a task's own",
        PARTLY,
        "a task runs with the modules of its worker",
    ),
    (
        "operators",
        (
            "KubernetesPodOperator",
            "DockerOperator",
            "DockerSwarmOperator",
            "GKEStartPodOperator",
            "EksPodOperator",
            "KubernetesJobOperator",
            "@task.docker",
            "@task.kubernetes",
        ),
        "a container image of a task's own",
        MISSING,
        "`container(image=...)` compiles and does not run",
    ),
    # Counted as sensors or as control flow.
    (
        "operators",
        ("@task.sensor", "@task.branch", "@task.short_circuit", "@task.run_if", "@task.skip_if"),
        None,
        "",
        "",
    ),
    (
        "operators",
        ("@task.*",),
        "the {} decorator",
        PARTLY,
        "`@task` only: the function calls the library itself",
    ),
    ("sensors", ("ExternalTaskSensor",), None, "", ""),
    (
        "sensors",
        ("*",),
        "sensors",
        MISSING,
        "no sensor: a task can only raise and be tried again under `Retry`",
    ),
    (
        "trigger_rules",
        ("all_success", "all_done"),
        "trigger rules all_success and all_done",
        BUILT,
        "`rule`, under the same names",
    ),
    (
        "trigger_rules",
        ("one_failed",),
        "trigger rule one_failed",
        PARTLY,
        "`any_failed` waits for every upstream task to end first",
    ),
    ("trigger_rules", ("unknown",), None, "", ""),
    (
        "trigger_rules",
        ("*",),
        "trigger rule {}",
        MISSING,
        "the rules are all_success, all_done and any_failed",
    ),
    ("pools", ("*",), "pools", BUILT, "`Limit`; `pool_slots` is `Limit.use(n)`"),
    (
        "callbacks",
        ("on_success_callback", "on_failure_callback"),
        "callbacks on success or failure",
        PARTLY,
        "a last task under the rule all_success or any_failed; it is given no context",
    ),
    (
        "callbacks",
        ("deadline", "sla_miss_callback"),
        "deadlines and SLA callbacks",
        MISSING,
        NO_DEADLINES,
    ),
    ("callbacks", ("*",), "callbacks on retry, start or skip", MISSING, "no callbacks"),
    (
        "timetables",
        (
            "cron",
            "@hourly",
            "@daily",
            "@weekly",
            "@monthly",
            "@quarterly",
            "@yearly",
            "@annually",
            "@midnight",
            "CronTriggerTimetable",
        ),
        "cron schedules",
        BUILT,
        "`cron()` and `daily()`",
    ),
    (
        "timetables",
        ("timedelta", "DeltaTriggerTimetable"),
        "interval schedules",
        BUILT,
        "`every()`",
    ),
    ("timetables", ("none",), "no schedule", BUILT, "a flow that is triggered by hand"),
    (
        "timetables",
        ("calendar interval",),
        "calendar intervals",
        PARTLY,
        "`cron()` can say monthly or yearly; `every()` takes a fixed interval",
    ),
    (
        "timetables",
        ("CronDataIntervalTimetable", "DeltaDataIntervalTimetable"),
        "data interval timetables",
        PARTLY,
        "`cron()` and `every()`: a run has a due time and no data interval",
    ),
    ("timetables", ("@once",), "the @once schedule", PARTLY, "trigger one run by hand"),
    (
        "timetables",
        ("assets", "PartitionedAssetTimetable", "AssetOrTimeSchedule"),
        "assets",
        MISSING,
        NO_ASSETS,
    ),
    ("timetables", ("custom timetable",), "custom timetables", MISSING, OWN_SCHEDULES),
    ("timetables", ("unknown",), None, "", ""),
    ("timetables", ("*",), "the {} schedule", MISSING, OWN_SCHEDULES),
    (
        "scheduling",
        ("catchup=True",),
        "catchup=True",
        PARTLY,
        "`catch_up` takes a window for missed times; no backfill before the first publication",
    ),
    (
        "scheduling",
        ("deferrable=True",),
        "deferrable operators",
        PARTLY,
        "a task that waits holds its place on a worker",
    ),
    ("scheduling", ("*",), None, "", ""),
    ("control_flow", ("branch",), "branching", MISSING, NO_BRANCH),
    (
        "control_flow",
        ("short circuit",),
        "short circuit and skip conditions",
        MISSING,
        "a task cannot skip the tasks after it",
    ),
    (
        "control_flow",
        ("latest only",),
        "latest_only",
        PARTLY,
        "`catch_up` none or latest starts no run for older times",
    ),
    (
        "control_flow",
        ("setup", "teardown"),
        "setup and teardown tasks",
        PARTLY,
        "the rule all_done runs a cleanup after any outcome, also when the setup failed",
    ),
    ("control_flow", ("TriggerDagRunOperator",), "starting another DAG", MISSING, "no sub-flows"),
    (
        "control_flow",
        ("ExternalTaskSensor", "ExternalTaskMarker"),
        "waiting for another DAG",
        MISSING,
        NO_OTHER_FLOW,
    ),
    (
        "control_flow",
        ("mapped over a value of the run",),
        "mapping over a value of the run",
        MISSING,
        "the graph is fixed when the flow is compiled",
    ),
    (
        "control_flow",
        ("mapped over a task's output",),
        "mapping over a task's output",
        MISSING,
        "the graph is fixed when the flow is compiled",
    ),
    (
        "control_flow",
        ("mapped over values in the file",),
        "mapping over values in the file",
        PARTLY,
        "a loop in the flow body; the outputs cannot be passed on as one list",
    ),
    (
        "control_flow",
        ("mapped over a computed value",),
        "mapping over a value the analyzer cannot follow",
        PARTLY,
        "a loop, if the values are known when the flow is compiled: look at these by hand",
    ),
    ("xcom", ("return value",), "values passed between tasks", BUILT, "typed task outputs"),
    (
        "xcom",
        ("xcom_pull",),
        "explicit xcom_pull",
        PARTLY,
        "pass what the task returned to the task that reads it",
    ),
    (
        "xcom",
        ("xcom_push",),
        "explicit xcom_push",
        PARTLY,
        "a task has one output, its return value: return a record",
    ),
    (
        "xcom",
        ("xcom_pull from another DAG",),
        "reading another DAG's values",
        MISSING,
        NO_OTHER_FLOW,
    ),
    ("connections", ("*",), "connections", *CONNECTIONS),
    (
        "variables_at_parse",
        ("*",),
        "Variables read while the file is parsed",
        PARTLY,
        "the flow module can read a file or the environment when it is compiled",
    ),
    (
        "variables_in_tasks",
        ("*",),
        "Variables read by tasks",
        PARTLY,
        "a flow parameter with a default, or the worker's environment; no store of values",
    ),
    ("templates", ("params",), "params in templates", BUILT, "flow parameters, typed"),
    ("templates", RUN_TIME_NAMES, RUN_TIME, PARTLY, PARTITION_ONLY),
    (
        "templates",
        (
            "ti",
            "task_instance",
            "dag_run",
            "run_id",
            "task_instance_key_str",
            "dag",
            "task",
            "macros",
        ),
        OTHER_CONTEXT,
        PARTLY,
        CONTEXT_HAS,
    ),
    ("context", RUN_TIME_NAMES, RUN_TIME, PARTLY, PARTITION_ONLY),
    ("context", CONTEXT_NAMES, OTHER_CONTEXT, PARTLY, CONTEXT_HAS),
    # Counted as Variables and as connections.
    ("templates", ("var", "conn"), None, "", ""),
    (
        "templates",
        ("*",),
        "template names the analyzer does not know",
        PARTLY,
        "no templates: look at these by hand (a user macro, a loop variable)",
    ),
    (
        "unbuilt_dag_arguments",
        ("dagrun_timeout",),
        "a time limit for a run",
        MISSING,
        "`timeout` is for a task",
    ),
    ("unbuilt_dag_arguments", ("fail_fast",), "fail_fast", MISSING, "nothing like it"),
    (
        "unbuilt_dag_arguments",
        ("deadline",),
        "deadlines and SLA callbacks",
        MISSING,
        NO_DEADLINES,
    ),
    (
        "unbuilt_dag_arguments",
        ("max_consecutive_failed_dag_runs",),
        "pausing after failed runs",
        MISSING,
        "a schedule is paused by hand",
    ),
    (
        "unbuilt_dag_arguments",
        ("is_paused_upon_creation",),
        "a DAG that starts paused",
        PARTLY,
        "pause the schedule after publishing",
    ),
    # Counted as callbacks.
    ("unbuilt_dag_arguments", ("on_success_callback", "on_failure_callback"), None, "", ""),
    ("unbuilt_task_arguments", ("sla",), "deadlines and SLA callbacks", MISSING, NO_DEADLINES),
    (
        "unbuilt_task_arguments",
        ("depends_on_past", "wait_for_downstream"),
        "waiting for the previous run",
        MISSING,
        "nothing like it",
    ),
    (
        "unbuilt_task_arguments",
        ("max_active_tis_per_dag",),
        "a cap on one task across runs",
        BUILT,
        "a `Limit` that this task alone uses",
    ),
    (
        "unbuilt_task_arguments",
        ("max_active_tis_per_dagrun",),
        "a cap on one task within a run",
        PARTLY,
        "`max_active_tasks` caps the tasks of a run together",
    ),
    ("unbuilt_task_arguments", ("outlets", "inlets"), "assets", MISSING, NO_ASSETS),
    (
        "unbuilt_task_arguments",
        ("executor_config",),
        "executor_config",
        MISSING,
        "`resources` and `mode` are written into the flow and nothing acts on them",
    ),
    (
        "unbuilt_task_arguments",
        ("run_as_user",),
        "run_as_user",
        MISSING,
        "tasks run as the agent's user",
    ),
    (
        "unbuilt_task_arguments",
        ("external_task_group_id",),
        "waiting for another DAG",
        MISSING,
        NO_OTHER_FLOW,
    ),
    ("other_features", ("task loops",), "task loops", MISSING, "no loops in a flow"),
    (
        "other_features",
        ("deadline alerts",),
        "deadlines and SLA callbacks",
        MISSING,
        NO_DEADLINES,
    ),
    (
        "other_features",
        ("human-in-the-loop tasks",),
        "human-in-the-loop tasks",
        MISSING,
        "nothing like it",
    ),
    # Partitioned assets, asset watchers and asset sensors.
    ("other_features", ("*",), "assets", MISSING, NO_ASSETS),
    (
        "provider_classes",
        (OLD_PATH,),
        "operators and hooks under old import paths",
        PARTLY,
        NO_OPERATORS,
    ),
    ("provider_classes", ("*",), "operators and hooks of {}", PARTLY, NO_OPERATORS),
)
