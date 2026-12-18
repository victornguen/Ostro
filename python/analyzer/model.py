"""What a scan produces: severities, reasons, DAGs with their feature counts, file records."""

import enum
from collections import Counter
from dataclasses import dataclass, field
from typing import NamedTuple


class Severity(enum.IntEnum):
    """How far a finding is from "runs unchanged". Weakest first, so `max` picks the worst."""

    UNCHANGED = enum.auto()
    NEEDS_INPUTS = enum.auto()
    UNKNOWN = enum.auto()
    MANUAL = enum.auto()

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


type Features = dict[Feature, Counter[str]]


def empty_features() -> Features:
    return {feature: Counter() for feature in Feature}


def merge_features(into: Features, other: Features) -> None:
    for feature, counts in other.items():
        into[feature].update(counts)


@dataclass(frozen=True)
class Reason:
    """Why a DAG cannot be called unchanged, and where in the source the cause is."""

    severity: Severity
    message: str
    file: str
    line: int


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

    @property
    def classification(self) -> Severity:
        return max((reason.severity for reason in self.reasons), default=Severity.UNCHANGED)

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


class FileStatus(enum.StrEnum):
    UNKNOWN = "unknown"
    NO_DAG = "no_dag"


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
