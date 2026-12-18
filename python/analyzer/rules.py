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
}

# Airflow features no design decision covers yet: never reported as unchanged.
UNCOVERED = {
    "airflow.sdk.LoopDecision": "task loops",
    "airflow.sdk.DeadlineAlert": "deadline alerts",
    "airflow.sdk.DeadlineReference": "deadline alerts",
    "airflow.sdk.PartitionedAssetTimetable": "partitioned assets",
    "airflow.sdk.CronPartitionTimetable": "partitioned assets",
    "airflow.sdk.AssetWatcher": "asset watchers",
    "airflow.providers.standard.operators.hitl": "human-in-the-loop tasks",
    "airflow.providers.standard.sensors.asset": "asset sensors",
}

# Arguments for features that the prototype does not have.
# The compiler refuses them as well, see compiler/extract.py.
UNBUILT_DAG_ARGUMENTS = (
    "dagrun_timeout",
    "fail_fast",
    "deadline",
    "max_consecutive_failed_dag_runs",
    "is_paused_upon_creation",
    "on_success_callback",
    "on_failure_callback",
)
# Of these, only None means no limit: the compiler tests them with `is not None`, so 0 is a limit.
LIMIT_ARGUMENTS = ("max_active_tis_per_dag", "max_active_tis_per_dagrun")
UNBUILT_TASK_ARGUMENTS = (
    "depends_on_past",
    "wait_for_downstream",
    "max_active_tis_per_dag",
    "max_active_tis_per_dagrun",
    "outlets",
    "executor_config",
    "run_as_user",
    "external_task_group_id",
)

# Modules whose import is known to work through the Task SDK.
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
DYNAMIC_CODE = {"exec", "eval", "compile", "__import__", "importlib.import_module", "setattr"}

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
