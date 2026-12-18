"""python -m analyzer DAG_DIRECTORY --json report.json --summary report.md"""

import argparse
import json
import random
from collections import Counter
from pathlib import Path

from .scan import FEATURES, SEVERITY, scan_tree


def report(root):
    dags, others = scan_tree(root)
    totals = {feature: Counter() for feature in FEATURES}
    for dag in dags:
        for feature in FEATURES:
            totals[feature].update(dag.features[feature])
    return {
        "format": 1,
        "dags": [
            {
                "dag_id": dag.dag_id,
                "file": dag.entry,
                "defined_at": f"{dag.file}:{dag.line}",
                "classification": dag.classification,
                "reasons": [
                    vars(r) for r in sorted(dag.reasons, key=lambda r: (r.file, r.line, r.message))
                ],
                **{feature: dict(sorted(dag.features[feature].items())) for feature in FEATURES},
            }
            for dag in dags
        ],
        "other_files": others,
        "totals": {
            "dags": len(dags),
            "classification": {
                name: sum(d.classification == name for d in dags) for name in reversed(SEVERITY)
            },
            "files_not_determined": sum(o["status"] == "unknown" for o in others),
            **{feature: dict(totals[feature].most_common()) for feature in FEATURES},
        },
    }


def summary(data, sample):
    totals = data["totals"]
    count = max(totals["dags"], 1)
    lines = [
        "# DAG analysis",
        "",
        f"{totals['dags']} DAG definitions. Static analysis only: nothing was imported or run.",
        "A definition inside a loop counts once. Feature counts are places in the source, not tasks per run.",
        "",
        "| Classification | DAGs | Share |",
        "| --- | ---: | ---: |",
    ]
    lines += [
        f"| {k} | {v} | {100 * v / count:.1f}% |"
        for k, v in reversed(totals["classification"].items())
    ]
    lines += [
        "",
        f"Files that may define DAGs but could not be determined: {totals['files_not_determined']}",
        "",
    ]
    lines += ["| In use | Top values |", "| --- | --- |"]
    for feature in FEATURES:
        top = ", ".join(f"{name} {n}" for name, n in list(totals[feature].items())[:8])
        lines.append(f"| {feature.replace('_', ' ')} | {top or 'none'} |")
    why = Counter((r["severity"], r["message"]) for d in data["dags"] for r in d["reasons"])
    lines += ["", "| Most common reasons | DAGs |", "| --- | ---: |"]
    lines += [f"| {severity}: {message} | {n} |" for (severity, message), n in why.most_common(10)]
    if sample:
        chosen = random.Random(0).sample(data["dags"], min(sample, len(data["dags"])))
        lines += [
            "",
            f"## Check these {len(chosen)} by hand",
            "",
            "| DAG | Says | Because | Correct? |",
            "| --- | --- | --- | --- |",
        ]
        for dag in chosen:
            reason = next(
                (r for r in dag["reasons"] if r["severity"] == dag["classification"]), None
            )
            because = (
                f"{reason['file']}:{reason['line']} {reason['message']}"
                if reason
                else "nothing found"
            )
            lines.append(
                f"| {dag['dag_id']} ({dag['defined_at']}) | {dag['classification']} | {because} | |"
            )
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--json", type=Path)
    parser.add_argument("--summary", type=Path)
    parser.add_argument("--sample", type=int, default=20, help="DAGs to list for a manual check")
    args = parser.parse_args()
    if not args.directory.is_dir():
        parser.error(f"{args.directory} is not a directory")
    data = report(args.directory)
    if args.json:
        args.json.write_text(json.dumps(data, indent=2) + "\n")
    text = summary(data, args.sample)
    if args.summary:
        args.summary.write_text(text)
    print(text)


if __name__ == "__main__":
    main()
