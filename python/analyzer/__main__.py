"""python -m analyzer DAG_DIRECTORY --json report.json --summary report.md"""

import argparse
import json
import random
import sys
from collections import Counter
from dataclasses import dataclass, field
from io import TextIOWrapper
from pathlib import Path
from typing import NamedTuple

from . import rules
from .discover import TASKS_WITHOUT_DAG, scan_tree
from .mentions import WITHOUT_MARK
from .model import (
    UNKNOWN_DAG_ID,
    Dag,
    Feature,
    FileStatus,
    Mention,
    OtherFile,
    Severity,
    Support,
    empty_features,
    merge_features,
)

FORMAT_VERSION = 2
TOP_VALUES = 8  # values listed per feature in the summary
TOP_REASONS = 10
DEFAULT_SAMPLE = 20
# A long chain of calls or a long sum of strings is deep for a tree, and is no fault of the file.
RECURSION_LIMIT = 20_000


class Row(NamedTuple):
    """One need, over the files that name it and the DAGs that were found to have it."""

    need: str
    support: Support
    files: int
    dags: int
    alone: int  # DAGs for which it is the only thing missing


@dataclass(frozen=True)
class Report:
    """A scan as it is shown: the JSON report and the Markdown summary, with their totals."""

    dags: list[Dag]
    other_files: list[OtherFile]
    mentions: dict[str, Mention] = field(default_factory=dict)
    uncounted: list[OtherFile] = field(default_factory=list)

    def classification_counts(self) -> dict[Severity, int]:
        """DAGs per classification, weakest first."""
        return {
            severity: sum(dag.classification == severity for dag in self.dags)
            for severity in Severity
        }

    def files_not_determined(self) -> int:
        return sum(other.status is FileStatus.UNKNOWN for other in self.other_files)

    def feature_totals(self) -> dict[Feature, list[tuple[str, int]]]:
        """Each feature's values over all DAGs, most used first."""
        totals = empty_features()
        for dag in self.dags:
            merge_features(totals, dag.features)
        return {feature: counts.most_common() for feature, counts in totals.items()}

    def rows(self) -> list[Row]:
        """Every need that a file names or a DAG was found to have, the one of most files first."""
        supports = {need: mention.support for need, mention in self.mentions.items()}
        dags: Counter[str] = Counter()
        alone: Counter[str] = Counter()
        for dag in self.dags:
            missing = dag.needs(rules.MISSING)
            needs = missing | dag.needs(rules.PARTLY) | dag.needs(rules.BUILT)
            supports |= needs
            dags.update(needs.keys())
            if len(missing) == 1:
                alone.update(missing.keys())
        found = [
            Row(
                need,
                support,
                len(self.mentions[need].files) if need in self.mentions else 0,
                dags[need],
                alone[need],
            )
            for need, support in supports.items()
        ]
        return sorted(found, key=lambda row: (-row.files, -row.dags, row.need))

    def gaps(self) -> list[Row]:
        """What DAGs need that is missing or only partly there, the need of most DAGs first."""
        found = [row for row in self.rows() if row.dags and row.support.status != rules.BUILT]
        return sorted(
            found, key=lambda row: (-row.dags, row.support.status != rules.MISSING, row.need)
        )

    def unread(self) -> int:
        """DAGs with something that could not be read, whatever their classification."""
        return sum(
            any(reason.severity is Severity.UNKNOWN for reason in dag.reasons) for dag in self.dags
        )

    def to_json(self) -> dict[str, object]:
        feature_totals = {
            feature.value: dict(values) for feature, values in self.feature_totals().items()
        }
        counts = self.classification_counts()
        return {
            "format": FORMAT_VERSION,
            "dags": [_dag_json(dag) for dag in self.dags],
            "other_files": [
                {"file": other.file, "status": other.status.value, "why": other.why}
                for other in self.other_files
            ],
            # Over every file that could be read, whether or not a DAG was found in it.
            "mentions": {
                row.need: self.mentions[row.need].files
                for row in self.rows()
                if row.need in self.mentions
            },
            "totals": {
                "dags": len(self.dags),
                "classification": {
                    severity.label: counts[severity] for severity in reversed(Severity)
                },
                "files_not_determined": self.files_not_determined(),
                "gaps": [
                    {
                        "needs": row.need,
                        "status": row.support.status,
                        "has": row.support.has,
                        "dags": row.dags,
                        "only_this_missing": row.alone,
                    }
                    for row in self.gaps()
                ],
                **feature_totals,
            },
        }

    def to_markdown(self, sample: int) -> str:
        lines = [
            "# DAG analysis",
            "",
            f"{len(self.dags)} DAG definitions. Static analysis only: nothing was imported or run.",
            "A definition inside a loop counts once. "
            "Feature counts are places in the source, not tasks per run.",
            "",
            *self._need_table(),
            "",
            *self._classification_table(),
            "",
            *self._provider_table(),
            *self._feature_table(),
            "",
            *self._reason_table(),
        ]
        if sample:
            lines += ["", *self._sample_table(sample)]
        return "\n".join(lines) + "\n"

    def _need_table(self) -> list[str]:
        """What stands between the DAGs and this system: what to build is decided by it."""
        counts = self.classification_counts()
        there = counts[Severity.CONVERTIBLE] + counts[Severity.NEEDS_INPUTS]
        open_dags = counts[Severity.UNKNOWN] + counts[Severity.MANUAL]
        unread = self.unread()
        computed = sum(dag.dag_id == UNKNOWN_DAG_ID for dag in self.dags)
        lost = sum(other.why == TASKS_WITHOUT_DAG for other in self.other_files)
        ignored = sum(other.status is FileStatus.IGNORED for other in self.other_files)
        return [
            "## What the files name, and what DAGs were found to need",
            "",
            "| Needs | Status | Files that name it | DAGs | DAGs that need only this "
            "| What this system has |",
            "| --- | --- | ---: | ---: | ---: | --- |",
            *(
                f"| {row.need} | {row.support.status} "
                f"| {'-' if row.need in WITHOUT_MARK else row.files} | {row.dags} "
                f"| {row.alone if row.support.status == rules.MISSING else '-'} "
                f"| {row.support.has} |"
                for row in self.rows()
            ),
            "",
            "The files are counted by the names in them, also in code that no DAG reaches, so the "
            "count is too high on purpose: a need that is not in this table is not in the files "
            "that could be read.",
            "Two things it cannot show: a name that is put together while the file runs, and what "
            "a package outside this directory needs. An argument that is written as off "
            "(`depends_on_past=False`) is not counted.",
            f"No name in a file shows these, so they have only DAGs: {', '.join(WITHOUT_MARK)}.",
            *self._uncounted(),
            "",
            f"{there} of {len(self.dags)} DAGs were read in full and need nothing that is missing; "
            f"{open_dags} more could not be settled.",
            f"Of the {there}: {counts[Severity.CONVERTIBLE]} convertible, "
            f"{counts[Severity.NEEDS_INPUTS]} need inputs. Of the {open_dags}: "
            f"{counts[Severity.UNKNOWN]} unknown, {counts[Severity.MANUAL]} manual.",
            f"{unread} {'DAG has' if unread == 1 else 'DAGs have'} parts that could not be read, "
            "the blocked ones included: what those parts need is in no count of DAGs.",
            f"DAG definitions whose id is computed, so that each can be many DAGs: {computed}",
            "Files that may define DAGs but could not be determined (their DAGs are in no count of "
            f"DAGs; the JSON report lists them): {self.files_not_determined()}, "
            f"of which {lost} make tasks. The others name something that could not be read.",
            f"Files named by an .airflowignore, in which no DAG was looked for: {ignored}",
            "Template names come from a textual match on `{{ ... }}` in strings, not from Jinja.",
            "Not looked at: per-task queues, priorities, e-mail alerts, `end_date`, what a task "
            "calls while it runs in a package or by a computed name, and templates kept in files "
            "of their own.",
        ]

    def _uncounted(self) -> list[str]:
        if not self.uncounted:
            return ["Every Python file could be read."]
        return [
            "",
            f"In no count, since they could not be read ({len(self.uncounted)}):",
            "",
            *(f"- {other.file}: {other.why}" for other in self.uncounted),
        ]

    def _classification_table(self) -> list[str]:
        total = max(len(self.dags), 1)
        return [
            "| Classification | DAGs | Share |",
            "| --- | ---: | ---: |",
            *(
                f"| {severity.label} | {count} | {100 * count / total:.1f}% |"
                for severity, count in self.classification_counts().items()
            ),
            "",
            "A convertible DAG still has to be rewritten with this system's SDK.",
        ]

    def _provider_table(self) -> list[str]:
        dags: Counter[str] = Counter()
        classes: dict[str, Counter[str]] = {}
        for dag in self.dags:
            used = set(dag.features[Feature.PROVIDERS])
            for value, count in dag.features[Feature.PROVIDER_CLASSES].items():
                package, _, label = value.rpartition(" ")
                used.add(package)
                classes.setdefault(package, Counter())[label] += count
            dags.update(used)
        if not dags:
            return []
        rows = []
        for package, count in sorted(dags.items(), key=lambda item: (-item[1], item[0])):
            named = classes.get(package, Counter()).most_common()
            shown = ", ".join(f"{label} {places}" for label, places in named)
            rows.append(f"| {package} | {count} | {shown or 'imported only'} |")
        return [
            "## Provider packages",
            "",
            "| Package | DAGs | Operator, sensor and hook classes (places) |",
            "| --- | ---: | --- |",
            *rows,
            "",
            "A package that a shared helper imports counts for every DAG that imports the helper.",
            "",
        ]

    def _feature_table(self) -> list[str]:
        rows = []
        for feature, values in self.feature_totals().items():
            if feature is Feature.PROVIDER_CLASSES:
                continue  # listed by package
            top = ", ".join(f"{name} {count}" for name, count in values[:TOP_VALUES])
            if len(values) > TOP_VALUES:
                top += f", and {len(values) - TOP_VALUES} more (see the JSON report)"
            rows.append(f"| {feature.replace('_', ' ')} | {top or 'none'} |")
        return ["| In use | Top values |", "| --- | --- |", *rows]

    def _reason_table(self) -> list[str]:
        why: Counter[str] = Counter()
        packages: Counter[str] = Counter()
        names: dict[str, set[str]] = {}
        for dag in self.dags:
            why.update({f"{r.severity.label}: {r.message}" for r in dag.reasons if not r.outside})
            outside = {r.outside for r in dag.reasons if r.outside}
            packages.update({name.partition(".")[0] for name in outside})
            for name in outside:
                names.setdefault(name.partition(".")[0], set()).add(name)
        return [
            "| Most common reasons | DAGs |",
            "| --- | ---: |",
            *(f"| {reason} | {count} |" for reason, count in why.most_common(TOP_REASONS)),
            # All of them: each is a question that only who knows the package can answer.
            *(
                f"| unknown: code of {package}, which is not in this directory: "
                f"{', '.join(sorted(names[package]))} | {count} |"
                for package, count in packages.most_common()
            ),
        ]

    def _sample_table(self, sample: int) -> list[str]:
        """A fixed random sample of DAGs, to be checked against the source by hand."""
        chosen = random.Random(0).sample(self.dags, min(sample, len(self.dags)))
        return [
            f"## Check these {len(chosen)} by hand",
            "",
            "| DAG | Says | Because | Correct? |",
            "| --- | --- | --- | --- |",
            *(
                f"| {dag.dag_id} ({dag.file}:{dag.line}) | {dag.classification.label} "
                f"| {_because(dag)} | |"
                for dag in chosen
            ),
        ]


def _dag_json(dag: Dag) -> dict[str, object]:
    return {
        "dag_id": dag.dag_id,
        "file": dag.entry,
        "defined_at": f"{dag.file}:{dag.line}",
        "classification": dag.classification.label,
        "reasons": [
            {
                "severity": reason.severity.label,
                "message": reason.message,
                "file": reason.file,
                "line": reason.line,
            }
            for reason in dag.sorted_reasons()
        ],
        **{feature.value: dict(sorted(dag.features[feature].items())) for feature in Feature},
        "blocked_by": list(dag.needs(rules.MISSING)),
        "partly": list(dag.needs(rules.PARTLY)),
        # Where what is read or passed stands. Operators, schedules and settings have no place here.
        "places": [
            {"feature": use.feature.value, "value": use.value, "at": f"{use.file}:{use.line}"}
            for use in sorted(dag.uses, key=lambda use: (use.file, use.line, use.column, use.value))
        ],
    }


def _because(dag: Dag) -> str:
    """What gives the DAG its classification."""
    if missing := dag.needs(rules.MISSING):
        return "needs " + ", ".join(missing)
    for reason in dag.sorted_reasons():
        if reason.severity == dag.classification:
            return f"{reason.file}:{reason.line} {reason.message}"
    if partly := dag.needs(rules.PARTLY):
        return "partly there: " + ", ".join(partly)
    return "nothing found"


def report(root: Path) -> Report:
    scan = scan_tree(root)
    return Report(scan.dags, scan.other_files, scan.mentions, scan.uncounted)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--json", type=Path)
    parser.add_argument("--summary", type=Path)
    parser.add_argument(
        "--sample", type=int, default=DEFAULT_SAMPLE, help="DAGs to list for a manual check"
    )
    args = parser.parse_args()
    if not args.directory.is_dir():
        parser.error(f"{args.directory} is not a directory")
    sys.setrecursionlimit(RECURSION_LIMIT)
    result = report(args.directory)
    if args.json:
        args.json.write_text(json.dumps(result.to_json(), indent=2) + "\n", encoding="utf-8")
    text = result.to_markdown(args.sample)
    if args.summary:
        args.summary.write_text(text, encoding="utf-8", errors="backslashreplace")
    if isinstance(sys.stdout, TextIOWrapper):  # a name can hold what the terminal cannot show
        sys.stdout.reconfigure(errors="backslashreplace")
    print(text)


if __name__ == "__main__":
    main()
