"""The parts of `oracle` that need no Airflow run: judging runs, reading results, fixture rows."""

import contextlib
import io
import json
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path

from oracle.compare_runs import (
    CompiledDag,
    Verdict,
    decide_verdict,
    describe_result,
    final,
    parse_not_built,
    parse_status,
    report,
    stagger_dates,
)
from oracle.cron import CronCase, to_ms
from oracle.trigger_rules import TriggerCase


def states(run, **tasks):
    return {"state": run, "tasks": tasks}


def result(dag_id, theirs, mine):
    return {"dag_id": dag_id, "file": f"{dag_id}.py", "airflow": theirs, "ostro": mine}


def refusal(dag_id, message):
    """What the agent logs: a JSON line whose text holds the refusal as a Python dict."""
    return json.dumps(
        {"dag_id": dag_id, "event": f"{{'message': '{message}', 'reason': 'not_implemented'}}"}
    )


class Final(unittest.TestCase):
    def test_what_is_not_over_is_not_ended(self):
        got = final("running", [("a", "-1", "success"), ("b", "0", "queued"), ("c", "1", "None")])
        self.assertEqual(
            got,
            states("running", **{"a[-1]": "success", "b[0]": "not ended", "c[1]": "not ended"}),
        )

    def test_every_final_state_is_kept(self):
        rows = [(s, "-1", s) for s in ("success", "failed", "skipped", "upstream_failed")]
        self.assertEqual(set(final("success", rows)["tasks"].values()), {s for _, _, s in rows})


class ParseStatus(unittest.TestCase):
    def test_rows_become_states_and_placeholders_are_dropped(self):
        got = parse_status("success", ["a\t-1\tsuccess", "loop\t-1\texpanded", "b\t2\trunning"])
        self.assertEqual(got, states("success", **{"a[-1]": "success", "b[2]": "not ended"}))

    def test_extra_columns_are_ignored(self):
        got = parse_status("failed", ["a\t-1\tfailed\textra"])
        self.assertEqual(got, states("failed", **{"a[-1]": "failed"}))

    def test_no_rows(self):
        self.assertEqual(parse_status("success", []), states("success"))


class ParseNotBuilt(unittest.TestCase):
    def test_reason_is_kept_with_generated_ids_masked(self):
        line = refusal("d1", "unsupported at /12345678-1234-1234-1234-123456789abc")
        self.assertEqual(parse_not_built([line]), {"d1": "unsupported at /…"})

    def test_lines_without_a_refusal_are_skipped(self):
        self.assertEqual(parse_not_built(['{"dag_id": "d1", "event": "started"}', ""]), {})

    def test_a_refusal_that_is_not_json_is_skipped(self):
        # Known gap, pinned until it is fixed: the DAG then shows as "different", not "not built".
        line = "{'message': 'no way', 'reason': 'not_implemented'}"
        self.assertEqual(parse_not_built([line]), {})

    def test_a_message_with_an_apostrophe_is_not_found(self):
        # Known gap, pinned until it is fixed: the pattern stops at the first apostrophe.
        self.assertEqual(parse_not_built([refusal("d1", "it's not built")]), {})

    def test_a_refusal_without_a_dag_is_filed_under_none(self):
        line = json.dumps({"event": "{'message': 'm', 'reason': 'not_implemented'}"})
        self.assertEqual(parse_not_built([line]), {None: "m"})


class Verdicts(unittest.TestCase):
    SAME = states("success", a="success", b="skipped")

    def test_same(self):
        got = decide_verdict(result("d", self.SAME, dict(self.SAME)), {})
        self.assertIs(got, Verdict.SAME)

    def test_different_run_state(self):
        mine = states("failed", a="success", b="skipped")
        self.assertIs(decide_verdict(result("d", self.SAME, mine), {}), Verdict.DIFFERENT)

    def test_different_task_state(self):
        mine = states("success", a="success", b="failed")
        self.assertIs(decide_verdict(result("d", self.SAME, mine), {}), Verdict.DIFFERENT)

    def test_a_task_only_one_side_has_is_different(self):
        mine = states("success", a="success")
        self.assertIs(decide_verdict(result("d", self.SAME, mine), {}), Verdict.DIFFERENT)

    def test_not_built_wins_over_same(self):
        got = decide_verdict(result("d", self.SAME, dict(self.SAME)), {"d": "why"})
        self.assertIs(got, Verdict.NOT_BUILT)

    def test_not_built_wins_over_different(self):
        mine = states("failed")
        self.assertIs(decide_verdict(result("d", self.SAME, mine), {"d": "why"}), Verdict.NOT_BUILT)

    def test_other_dags_in_the_refusals_do_not_matter(self):
        got = decide_verdict(result("d", self.SAME, dict(self.SAME)), {"e": "why"})
        self.assertIs(got, Verdict.SAME)

    def test_the_words_are_the_ones_the_report_prints(self):
        self.assertEqual([v.value for v in Verdict], ["same", "not built", "different"])


class Describe(unittest.TestCase):
    def test_same_prints_one_line_with_a_trailing_space(self):
        run = states("success", a="success")
        lines = describe_result(result("d", run, run), Verdict.SAME, {})
        self.assertEqual(lines, ["same      d success success "])

    def test_different_lists_each_task_that_differs(self):
        theirs = states("success", a="success", b="skipped", c="success")
        mine = states("failed", a="success", b="failed", d="success")
        lines = describe_result(result("d", theirs, mine), Verdict.DIFFERENT, {})
        self.assertEqual(
            lines,
            [
                "different d success failed ",
                "           b skipped failed",
                "           c success None",
                "           d None success",
            ],
        )

    def test_not_built_ends_with_the_reason(self):
        run = states("failed")
        lines = describe_result(result("d", run, run), Verdict.NOT_BUILT, {"d": "no way"})
        self.assertEqual(lines, ["not built d failed failed no way"])


class Report(unittest.TestCase):
    def test_prints_every_dag_and_a_count_by_verdict(self):
        same, other = states("success", a="success"), states("failed", a="failed")
        results = [result("d1", same, same), result("d2", same, other), result("d3", same, same)]
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "agent" / "logs").mkdir(parents=True)
            (out / "agent" / "logs" / "w.log").write_text(refusal("d3", "no way") + "\n")
            (out / "runs.json").write_text(json.dumps(results))
            printed = io.StringIO()
            with contextlib.redirect_stdout(printed):
                report(out)
        self.assertEqual(
            printed.getvalue().splitlines(),
            [
                "same      d1 success success ",
                "different d2 success failed ",
                "           a success failed",
                "not built d3 success success no way",
                "{'same': 1, 'different': 1, 'not built': 1}",
            ],
        )


class Dates(unittest.TestCase):
    def test_each_dag_gets_its_own_minute_going_back(self):
        dags: list[CompiledDag] = [
            {"dag_id": n, "file": "f", "graph": "g", "version": "v"} for n in "abc"
        ]
        stagger_dates(dags, datetime(2026, 1, 1, 12, 0, tzinfo=UTC))
        self.assertEqual(
            [dag["date"] for dag in dags],
            ["2026-01-01T12:00:00+00:00", "2026-01-01T11:59:00+00:00", "2026-01-01T11:58:00+00:00"],
        )


class FixtureRows(unittest.TestCase):
    """The Rust tests read these rows by position, so the field order is a contract."""

    def test_cron_row_is_a_flat_json_array(self):
        row = CronCase("* * * * *", "UTC", 1000, [2000, 3000], 500)
        self.assertEqual(json.dumps(row), '["* * * * *", "UTC", 1000, [2000, 3000], 500]')

    def test_trigger_row_is_a_flat_json_array(self):
        row = TriggerCase("all_done", 0, ["success", None], "run")
        self.assertEqual(json.dumps(row), '["all_done", 0, ["success", null], "run"]')

    def test_milliseconds_since_the_epoch(self):
        self.assertEqual(to_ms(datetime(1970, 1, 1, 0, 0, 1, 500000, tzinfo=UTC)), 1500)


if __name__ == "__main__":
    unittest.main()
