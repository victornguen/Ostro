"""python -m analyzer DAG_DIRECTORY --json report.json --summary report.md"""

import argparse
import json
import random
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from .discover import scan_tree
from .model import Dag, Feature, FileStatus, OtherFile, Severity, empty_features, merge_features

FORMAT_VERSION = 1
TOP_VALUES = 8  # values listed per feature in the summary
TOP_REASONS = 10
DEFAULT_SAMPLE = 20


@dataclass(frozen=True)
class Report:
    """A scan as it is shown: the JSON report and the Markdown summary, with their totals."""

    dags: list[Dag]
    other_files: list[OtherFile]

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
            "totals": {
                "dags": len(self.dags),
                "classification": {
                    severity.label: counts[severity] for severity in reversed(Severity)
                },
                "files_not_determined": self.files_not_determined(),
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
            *self._classification_table(),
            "",
            "Files that may define DAGs but could not be determined: "
            f"{self.files_not_determined()}",
            "",
            *self._feature_table(),
            "",
            *self._reason_table(),
        ]
        if sample:
            lines += ["", *self._sample_table(sample)]
        return "\n".join(lines) + "\n"

    def _classification_table(self) -> list[str]:
        total = max(len(self.dags), 1)
        return [
            "| Classification | DAGs | Share |",
            "| --- | ---: | ---: |",
            *(
                f"| {severity.label} | {count} | {100 * count / total:.1f}% |"
                for severity, count in self.classification_counts().items()
            ),
        ]

    def _feature_table(self) -> list[str]:
        rows = []
        for feature, values in self.feature_totals().items():
            top = ", ".join(f"{name} {count}" for name, count in values[:TOP_VALUES])
            rows.append(f"| {feature.replace('_', ' ')} | {top or 'none'} |")
        return ["| In use | Top values |", "| --- | --- |", *rows]

    def _reason_table(self) -> list[str]:
        why = Counter(
            (reason.severity.label, reason.message)
            for dag in self.dags
            for reason in dag.sorted_reasons()
        )
        return [
            "| Most common reasons | DAGs |",
            "| --- | ---: |",
            *(
                f"| {severity}: {message} | {count} |"
                for (severity, message), count in why.most_common(TOP_REASONS)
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
    }


def _because(dag: Dag) -> str:
    """The first reason that gives the DAG its classification."""
    for reason in dag.sorted_reasons():
        if reason.severity == dag.classification:
            return f"{reason.file}:{reason.line} {reason.message}"
    return "nothing found"


def report(root: Path) -> Report:
    scan = scan_tree(root)
    return Report(scan.dags, scan.other_files)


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
    result = report(args.directory)
    if args.json:
        args.json.write_text(json.dumps(result.to_json(), indent=2) + "\n", encoding="utf-8")
    text = result.to_markdown(args.sample)
    if args.summary:
        args.summary.write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
