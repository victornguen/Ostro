"""What a scan produces: severities, reasons, DAGs with their feature counts, file records."""

import enum
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import NamedTuple

from . import rules


class Severity(enum.IntEnum):
    """How far a finding is from a DAG that can be converted: rewritten with this system's SDK.

    Weakest first, so `max` picks the worst. BLOCKED is last: every other finding is work that can
    be done today, while a DAG that needs something this system lacks cannot move whatever else is
    done to it.
    """

    CONVERTIBLE = enum.auto()
    NEEDS_INPUTS = enum.auto()
    UNKNOWN = enum.auto()
    MANUAL = enum.auto()
    BLOCKED = enum.auto()

    @property
    def label(self) -> str:
        """The spelling used in the JSON report and the summary."""
        return self.name.lower()


class Feature(enum.StrEnum):
    """What the report counts per DAG. The declaration order is the order of the output."""

    OPERATORS = "operators"
    TRIGGER_RULES = "trigger_rules"
    POOLS = "pools"
    SENSORS = "sensors"
    CALLBACKS = "callbacks"
    MAPPED_TASKS = "mapped_tasks"
    TIMETABLES = "timetables"
    PROVIDERS = "providers"
    PROVIDER_CLASSES = "provider_classes"  # "package Class"; the class has no space
    CONNECTIONS = "connections"
    VARIABLES_AT_PARSE = "variables_at_parse"
    VARIABLES_IN_TASKS = "variables_in_tasks"
    XCOM = "xcom"
    TEMPLATES = "templates"
    CONTEXT = "context"  # read from the context of a task
    CONTROL_FLOW = "control_flow"
    SCHEDULING = "scheduling"
    DAG_ARGUMENTS = "unbuilt_dag_arguments"
    TASK_ARGUMENTS = "unbuilt_task_arguments"
    OTHER_FEATURES = "other_features"


type Features = dict[Feature, Counter[str]]


def empty_features() -> Features:
    return {feature: Counter() for feature in Feature}


def merge_features(into: Features, other: Features) -> None:
    for feature, counts in other.items():
        into[feature].update(counts)


class Use(NamedTuple):
    """Something that is counted once for each place in the source that has it."""

    feature: Feature
    value: str
    file: str
    line: int
    column: int


class Support(NamedTuple):
    """What this system has for something a DAG needs."""

    status: str  # rules.BUILT, rules.PARTLY or rules.MISSING
    has: str


_ROWS = {
    (feature, value): (need, Support(status, has))
    for feature, values, need, status, has in rules.SUPPORT
    for value in values
}


def support(feature: Feature, value: str) -> tuple[str, Support] | None:
    """What a counted value needs, by the table in `rules`, and what the system has for it."""
    if feature is Feature.PROVIDER_CLASSES:
        value, _, label = value.rpartition(" ")
        if row := _ROWS.get((Feature.OPERATORS, label)):  # a subclass is listed under its own name
            need, found = row
            return (need.format(label), found) if need else None
        if _counted_elsewhere(value, label):
            return None
    keys = [value, "@task.*", "*"] if value.startswith("@task.") else [value, "*"]
    for key in keys:
        if (row := _ROWS.get((feature, key))) is not None:
            need, found = row
            return (need.format(value), found) if need else None
    return None


def is_branch(label: str) -> bool:
    return any(mark in label for mark in rules.BRANCH_MARKS)


def _counted_elsewhere(package: str, label: str) -> bool:
    """A class that is counted as control flow or as a sensor, which its package does not add to."""
    return (
        label in rules.CONTROL_CLASSES
        or is_branch(label)
        or (label.endswith("Sensor") and package in ("airflow.providers.standard", rules.OLD_PATH))
    )


@dataclass(frozen=True)
class Reason:
    """Why a DAG is not plainly convertible, and where in the source the cause is."""

    severity: Severity
    message: str
    file: str
    line: int
    outside: str = ""  # what the reason is about, when its package is not in the tree


# Stands in for a dag_id that cannot be computed. Airflow accepts only letters, digits, dashes, dots
# and underscores in an id, so no DAG can have this one.
UNKNOWN_DAG_ID = "(computed)"


@dataclass
class Dag:
    dag_id: str
    file: str  # where the DAG is defined
    line: int
    entry: (
        str  # the file the scan started from; differs from `file` when a helper module defines it
    )
    reasons: set[Reason] = field(default_factory=set)
    features: Features = field(default_factory=empty_features)
    uses: set[Use] = field(default_factory=set)  # added to `features` when the file is walked

    @property
    def classification(self) -> Severity:
        if self.needs(rules.MISSING):
            return Severity.BLOCKED
        return max((reason.severity for reason in self.reasons), default=Severity.CONVERTIBLE)

    def needs(self, status: str) -> dict[str, Support]:
        """What the DAG needs for which the system's support has this status, by name."""
        found = (
            support(feature, value) for feature, counts in self.features.items() for value in counts
        )
        return dict(sorted(row for row in found if row and row[1].status == status))

    def sorted_reasons(self) -> list[Reason]:
        return sorted(self.reasons, key=lambda reason: (reason.file, reason.line, reason.message))


class Verdict(NamedTuple):
    """What the rules say about a name: severity and reason text, before it has a location."""

    severity: Severity
    message: str


@dataclass(frozen=True)
class TaskKind:
    """What calling a name creates: an operator, a sensor or a decorated task."""

    label: str
    is_sensor: bool
    trusted: bool  # the class or decorator comes from Airflow or from code that was read

    @property
    def is_decorated(self) -> bool:
        """Made by calling a function decorated with `@task` or the like, not by a class."""
        return self.label.startswith("@task")


@dataclass
class Orphan:
    """A task created outside any DAG, which counts for every DAG in its file."""

    features: Features
    file: str
    line: int


@dataclass
class FileResult:
    """What walking one file found."""

    dags: list[Dag]
    file_reasons: set[Reason]  # findings made outside any DAG; every DAG of the file gets them
    loose_tasks: bool  # tasks were made outside any DAG
    modules: set[Path]  # the files that were read for it


class Mention(NamedTuple):
    """The files that name something of Airflow, and what this system has for it."""

    support: Support
    files: list[str]


class FileStatus(enum.StrEnum):
    UNKNOWN = "unknown"
    NO_DAG = "no_dag"
    IGNORED = "ignored"  # by an .airflowignore


@dataclass(frozen=True)
class OtherFile:
    """A file that yielded no DAG, and why."""

    file: str
    status: FileStatus
    why: str


@dataclass
class TreeScan:
    dags: list[Dag]
    other_files: list[OtherFile]
    mentions: dict[str, Mention]  # by need
    uncounted: list[OtherFile]  # files that are not in `mentions`
