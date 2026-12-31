"""Unit tests for the helper scripts. They are not a package, so each is loaded by its path."""

import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from email.message import Message
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest import mock

ROOT = Path(__file__).parents[2]


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses look their module up here
    spec.loader.exec_module(module)
    return module


check_licenses = load("check_licenses")
check_npm_licenses = load("check_npm_licenses")
sim_mutants = load("sim_mutants")


def metadata(**fields):
    message = Message()
    for key, value in fields.items():
        for item in value if isinstance(value, list) else [value]:
            message[key.replace("_", "-")] = item
    return message


def package(name, **fields):
    return SimpleNamespace(metadata=metadata(Name=name, **fields))


class Allowed(unittest.TestCase):
    def test_one_side_of_or_is_enough(self):
        self.assertTrue(check_licenses.allowed("GPL-2.0 OR MIT"))

    def test_and_needs_both(self):
        self.assertTrue(check_licenses.allowed("MIT AND PSF-2.0"))
        self.assertFalse(check_licenses.allowed("MIT AND GPL-2.0"))

    def test_plain(self):
        self.assertTrue(check_licenses.allowed("MIT"))
        self.assertFalse(check_licenses.allowed("GPL-2.0"))

    def test_nothing_is_not_allowed(self):
        self.assertFalse(check_licenses.allowed(""))

    def test_parentheses_and_with_are_refused(self):
        self.assertFalse(check_licenses.allowed("(MIT OR Apache-2.0)"))
        self.assertFalse(check_licenses.allowed("MIT WITH Classpath-exception-2.0"))


class Licence(unittest.TestCase):
    def test_an_spdx_expression_comes_first(self):
        meta = metadata(License_Expression="MIT OR Apache-2.0", License="GPL")
        self.assertEqual(check_licenses.licence(meta), "MIT OR Apache-2.0")

    def test_classifiers_are_turned_into_names(self):
        meta = metadata(
            Classifier=[
                "License :: OSI Approved",
                "License :: OSI Approved :: Apache Software License",
                "Programming Language :: Python",
            ]
        )
        self.assertEqual(check_licenses.licence(meta), "Apache-2.0")

    def test_several_classifiers_must_all_be_allowed(self):
        meta = metadata(
            Classifier=[
                "License :: OSI Approved :: MIT License",
                "License :: OSI Approved :: GNU General Public License (GPL)",
            ]
        )
        self.assertEqual(check_licenses.licence(meta), "MIT AND GNU General Public License (GPL)")

    def test_the_licence_field_is_the_last_resort(self):
        self.assertEqual(check_licenses.licence(metadata(License="  BSD  ")), "BSD-3-Clause")

    def test_no_metadata_gives_an_empty_text(self):
        self.assertEqual(check_licenses.licence(metadata()), "")


class LicencesByPackage(unittest.TestCase):
    def test_names_are_normalised(self):
        found = check_licenses.licences_by_package(
            [package("Foo_Bar.baz", License_Expression="MIT")]
        )
        self.assertEqual(found, [("foo-bar-baz", "MIT")])

    def test_a_chosen_licence_replaces_the_one_of_an_installed_package(self):
        found = check_licenses.licences_by_package([package("text-unidecode", License="GPL")])
        self.assertEqual(found, [("text-unidecode", "Artistic")])

    def test_a_chosen_licence_is_not_added_for_a_missing_package(self):
        self.assertEqual(check_licenses.licences_by_package([]), [])

    def test_a_duplicate_is_checked_as_well(self):
        found = check_licenses.licences_by_package(
            [
                package("dup", License_Expression="GPL-2.0"),
                package("dup", License_Expression="MIT"),
            ]
        )
        self.assertEqual(found, [("dup", "GPL-2.0"), ("dup", "MIT")])

    def test_a_distribution_without_a_name_is_kept(self):
        found = check_licenses.licences_by_package(
            [SimpleNamespace(metadata=metadata(License_Expression="MIT"))]
        )
        self.assertEqual(found, [(None, "MIT")])


class CheckLicensesMain(unittest.TestCase):
    def run_main(self, installed):
        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(check_licenses, "distributions", return_value=installed),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            code = check_licenses.main()
        return code, out.getvalue(), err.getvalue()

    def test_all_allowed(self):
        code, out, err = self.run_main([package("a", License_Expression="MIT")])
        self.assertEqual((code, out, err), (0, "1 packages checked, 0 rejected\n", ""))

    def test_a_rejected_package_is_named_and_the_code_is_one(self):
        code, out, err = self.run_main(
            [package("a", License_Expression="MIT"), package("b", License_Expression="GPL-2.0")]
        )
        self.assertEqual(code, 1)
        self.assertEqual(out, "2 packages checked, 1 rejected\n")
        self.assertEqual(err, "b: GPL-2.0\n")

    def test_a_rejected_duplicate_is_not_hidden_by_an_allowed_one(self):
        code, out, err = self.run_main(
            [package("a", License_Expression="GPL-2.0"), package("a", License_Expression="MIT")]
        )
        self.assertEqual((code, out, err), (1, "2 packages checked, 1 rejected\n", "a: GPL-2.0\n"))

    def test_a_distribution_without_a_name_is_rejected(self):
        nameless = SimpleNamespace(metadata=metadata(License_Expression="MIT"))
        code, out, err = self.run_main([nameless])
        self.assertEqual(
            (code, out, err), (1, "1 packages checked, 1 rejected\n", "<no name>: MIT\n")
        )

    def test_a_package_without_licence_metadata_is_said_so(self):
        code, _, err = self.run_main([package("a")])
        self.assertEqual((code, err), (1, "a: no licence metadata\n"))


class NpmAllowed(unittest.TestCase):
    def test_plain(self):
        self.assertTrue(check_npm_licenses.allowed("MIT"))
        self.assertTrue(check_npm_licenses.allowed("OFL-1.1"))
        self.assertFalse(check_npm_licenses.allowed("GPL-3.0-only"))
        self.assertFalse(check_npm_licenses.allowed(""))

    def test_and_needs_every_side_and_or_one(self):
        self.assertTrue(check_npm_licenses.allowed("GPL-2.0 OR MIT"))
        self.assertTrue(check_npm_licenses.allowed("(Apache-2.0 AND BSD-3-Clause)"))
        self.assertFalse(check_npm_licenses.allowed("MIT AND GPL-2.0"))

    def test_and_binds_tighter_than_or_and_parentheses_group(self):
        self.assertTrue(check_npm_licenses.allowed("MIT OR GPL-2.0 AND SSPL-1.0"))
        self.assertTrue(check_npm_licenses.allowed("GPL-2.0 AND SSPL-1.0 OR MIT"))
        self.assertFalse(check_npm_licenses.allowed("(MIT OR GPL-2.0) AND SSPL-1.0"))
        self.assertTrue(check_npm_licenses.allowed("((GPL-2.0 OR ISC) AND MIT)"))

    def test_what_cannot_be_read_is_refused(self):
        for text in [
            "MIT WITH Classpath-exception-2.0",
            "(MIT",
            "MIT)",
            "MIT OR",
            "MIT OR AND",
            "MIT or Apache-2.0",
            "SEE LICENSE IN LICENSE",
            "UNLICENSED",
        ]:
            with self.subTest(text):
                self.assertFalse(check_npm_licenses.allowed(text))


class CheckNpmLicensesMain(unittest.TestCase):
    def run_main(self, lock):
        out, err = io.StringIO(), io.StringIO()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, "package-lock.json")
            path.write_text(json.dumps(lock))
            with redirect_stdout(out), redirect_stderr(err):
                code = check_npm_licenses.main(path)
        return code, out.getvalue(), err.getvalue()

    def test_all_allowed_and_the_project_itself_is_not_checked(self):
        lock = {"packages": {"": {"name": "ui"}, "node_modules/a": {"license": "MIT"}}}
        self.assertEqual(self.run_main(lock), (0, "1 packages checked, 0 rejected\n", ""))

    def test_a_link_is_not_checked_but_what_it_points_at_is(self):
        lock = {
            "packages": {
                "": {"name": "site"},
                "node_modules/a": {"resolved": "stubs/a", "link": True},
                "stubs/a": {"version": "0.0.0", "license": "GPL-3.0-only"},
            }
        }
        code, out, err = self.run_main(lock)
        self.assertEqual((code, out), (1, "1 packages checked, 1 rejected\n"))
        self.assertIn("a@0.0.0: GPL-3.0-only", err)

    def test_each_rejected_package_is_named_with_its_version(self):
        packages = {
            "node_modules/a": {"version": "1.0.0", "license": "MIT"},
            "node_modules/a/node_modules/@s/b": {"version": "2.0.0", "license": "GPL-2.0"},
            "node_modules/c": {"version": "3.0.0"},
            "node_modules/d": {"version": "4.0.0", "license": {"type": "MIT"}},
        }
        code, out, err = self.run_main({"packages": packages})
        self.assertEqual((code, out), (1, "4 packages checked, 3 rejected\n"))
        self.assertEqual(
            err,
            "@s/b@2.0.0: GPL-2.0\nc@3.0.0: no licence metadata\nd@4.0.0: no licence metadata\n",
        )

    def test_a_lockfile_that_lists_no_packages_fails(self):
        for lock in [{"lockfileVersion": 1, "dependencies": {}}, {"packages": {"": {}}}]:
            with self.subTest(lock):
                code, out, err = self.run_main(lock)
                self.assertEqual((code, out), (1, ""))
                self.assertIn("no packages", err)


class MutantApply(unittest.TestCase):
    def mutant(self, old="b"):
        return sim_mutants.Mutant("breaks it", "f.rs", old, "X")

    def test_replaces_the_one_match(self):
        self.assertEqual(self.mutant().apply("a b c"), "a X c")

    def test_a_missing_match_is_an_error(self):
        with self.assertRaisesRegex(sim_mutants.MutantError, "does not apply any more: breaks it"):
            self.mutant().apply("a c")

    def test_two_matches_are_an_error(self):
        with self.assertRaises(sim_mutants.MutantError):
            self.mutant().apply("a b b")

    def test_the_source_is_not_changed(self):
        source = "a b c"
        self.mutant().apply(source)
        self.assertEqual(source, "a b c")

    def test_mutants_break_the_core_of_facts_or_the_simulator(self):
        allowed = ("crates/core/src/leader", "crates/core/src/state", "crates/sim/src/")
        for mutant in sim_mutants.MUTANTS + sim_mutants.HARMLESS:
            for file, _, _ in mutant.edits():
                with self.subTest(mutant.what, file=file):
                    self.assertTrue(file.startswith(allowed), file)

    def test_every_edit_of_every_mutant_still_applies_to_the_source_exactly_once(self):
        for mutant in sim_mutants.MUTANTS + sim_mutants.HARMLESS:
            for file, old, new in mutant.edits():
                with self.subTest(mutant.what, old=old):
                    self.assertNotEqual(old, new)
                    sim_mutants.apply_edit(mutant.what, (ROOT / file).read_text(), old, new)

    def test_the_names_of_the_mutants_differ(self):
        names = [mutant.what for mutant in sim_mutants.MUTANTS + sim_mutants.HARMLESS]
        self.assertEqual(len(names), len(set(names)))


def finished(returncode, stderr=""):
    return subprocess.CompletedProcess([], returncode, stdout="", stderr=stderr)


class Outcome(unittest.TestCase):
    PANIC = (
        "thread 'main' panicked at crates/sim/src/lib.rs:10:5:\n"
        "assertion failed: pool limit: 3 > 2\n"
    )
    MUTANT = sim_mutants.Mutant("breaks it", "f.rs", "a", "b")

    def outcome(self, run):
        return sim_mutants.outcome(self.MUTANT, run)

    def test_a_clean_run_means_the_mutant_survived(self):
        self.assertEqual(self.outcome(finished(0)), "SURVIVED")

    def test_a_panic_names_its_reason(self):
        self.assertEqual(self.outcome(finished(101, self.PANIC)), "caught by pool limit")

    def test_reasons_are_sorted_and_unique(self):
        stderr = (
            "panicked at x\nb reason: 1\npanicked at y\na reason: 2\npanicked at z\nb reason: 3\n"
        )
        self.assertEqual(sim_mutants.panic_reasons(stderr), ["a reason", "b reason"])

    def test_a_failure_without_a_panic_is_an_error_of_the_run(self):
        message = r"(?s)breaks it.*exit code 137.*Killed"
        with self.assertRaisesRegex(sim_mutants.MutantError, message):
            self.outcome(finished(137, "Killed"))

    def test_a_mutant_that_does_not_compile_is_an_error_of_the_run(self):
        with self.assertRaisesRegex(sim_mutants.MutantError, "does not compile: breaks it"):
            self.outcome(finished(101, "error: could not compile `ostro-core`\n" + self.PANIC))


class RunCommand(unittest.TestCase):
    def test_the_output_and_the_code_come_back(self):
        run = sim_mutants.run_command(["sh", "-c", "echo out; echo err >&2; exit 3"], Path(), 30)
        self.assertEqual((run.returncode, run.stdout, run.stderr), (3, "out\n", "err\n"))

    def test_a_command_that_is_too_slow_is_stopped_with_its_children(self):
        started = time.monotonic()
        with self.assertRaises(subprocess.TimeoutExpired):
            sim_mutants.run_command(["sh", "-c", "sleep 30 & wait"], Path(), 0.5)
        self.assertLess(time.monotonic() - started, 10)


class TryMutant(unittest.TestCase):
    def test_every_edit_is_made_for_the_run_and_undone_after_it(self):
        mutant = sim_mutants.Mutant(
            "two places", "f.rs", "a", "b", (("f.rs", "c", "d"), ("g.rs", "e", "f"))
        )
        seen = {}

        def look(_command, directory, _timeout):
            seen.update({name: (directory / name).read_text() for name in ("f.rs", "g.rs")})
            return finished(0)

        with tempfile.TemporaryDirectory() as directory:
            copy = Path(directory)
            (copy / "f.rs").write_text("a c")
            (copy / "g.rs").write_text("e")
            with mock.patch.object(sim_mutants, "run_command", side_effect=look):
                sim_mutants.try_mutant(mutant, copy, "10")
            after = {name: (copy / name).read_text() for name in ("f.rs", "g.rs")}
        self.assertEqual(seen, {"f.rs": "b d", "g.rs": "f"})
        self.assertEqual(after, {"f.rs": "a c", "g.rs": "e"})

    def test_a_timeout_is_an_error_of_the_run_and_the_source_is_restored(self):
        mutant = sim_mutants.Mutant("loops for ever", "f.rs", "a", "b")
        with tempfile.TemporaryDirectory() as directory:
            copy = Path(directory)
            (copy / "f.rs").write_text("a")
            timeout = subprocess.TimeoutExpired("cargo", 1)
            with (
                mock.patch.object(sim_mutants, "run_command", side_effect=timeout),
                self.assertRaisesRegex(sim_mutants.MutantError, "loops for ever: no answer after"),
            ):
                sim_mutants.try_mutant(mutant, copy, "10")
            self.assertEqual((copy / "f.rs").read_text(), "a")

    def test_the_timeout_leaves_room_for_a_build_and_the_default_seeds(self):
        # A release build of the copy takes a few minutes, 100,000 simulations about half a minute.
        self.assertGreaterEqual(sim_mutants.MUTANT_TIMEOUT, 15 * 60)


class CopySources(unittest.TestCase):
    def git(self, root, *arguments):
        subprocess.run(["git", *arguments], cwd=root, check=True, capture_output=True)

    def test_a_tracked_file_that_was_deleted_is_not_copied(self):
        with tempfile.TemporaryDirectory() as directory:
            root, copy = Path(directory, "repo"), Path(directory, "copy")
            (root / "crates").mkdir(parents=True)
            (root / "crates" / "kept.rs").write_text("kept")
            (root / "crates" / "deleted.rs").write_text("deleted")
            (root / "docs.md").write_text("not rust")
            self.git(root, "init", "-q")
            self.git(root, "add", ".")
            (root / "crates" / "deleted.rs").unlink()
            (root / "crates" / "new.rs").write_text("untracked")
            with mock.patch.object(sim_mutants, "ROOT", root):
                sim_mutants.copy_sources(copy)
            self.assertEqual(
                sorted(path.name for path in copy.rglob("*") if path.is_file()),
                ["kept.rs", "new.rs"],
            )


class SimMutantsMain(unittest.TestCase):
    def main(self, **patches):
        err = io.StringIO()
        with (
            mock.patch.object(sim_mutants, "run_all", **patches),
            mock.patch.object(sys, "argv", ["sim_mutants.py"]),
            redirect_stderr(err),
        ):
            return sim_mutants.main(), err.getvalue()

    def test_all_caught(self):
        self.assertEqual(self.main(return_value=0), (0, ""))

    def test_a_survivor_gives_a_failure(self):
        self.assertEqual(
            self.main(return_value=2), (1, "2 mutants survived, or harmless ones were caught\n")
        )

    def test_an_error_of_the_run_gives_a_failure_with_the_message(self):
        code, err = self.main(side_effect=sim_mutants.MutantError("it broke"))
        self.assertEqual((code, err), (1, "it broke\n"))


if __name__ == "__main__":
    unittest.main()
