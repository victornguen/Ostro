"""Unit tests for the helper scripts. They are not a package, so each is loaded by its path."""

import importlib.util
import io
import sys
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
        self.assertEqual(found, {"foo-bar-baz": "MIT"})

    def test_a_chosen_licence_is_added_for_an_installed_package(self):
        found = check_licenses.licences_by_package([package("text-unidecode", License="GPL")])
        self.assertEqual(found, {"text-unidecode": "Artistic"})

    def test_a_chosen_licence_is_not_added_for_a_missing_package(self):
        self.assertEqual(check_licenses.licences_by_package([]), {})

    def test_a_duplicate_hides_the_first(self):
        # Known gap, pinned until it is fixed: the last distribution of a name wins, so a rejected
        # one in the user site can be hidden by an allowed one in the venv.
        found = check_licenses.licences_by_package(
            [
                package("dup", License_Expression="GPL-2.0"),
                package("dup", License_Expression="MIT"),
            ]
        )
        self.assertEqual(found, {"dup": "MIT"})

    def test_a_distribution_without_a_name_fails(self):
        # Known gap, pinned until it is fixed: the name is assumed to exist.
        with self.assertRaises(TypeError):
            check_licenses.licences_by_package([SimpleNamespace(metadata=metadata())])


class Main(unittest.TestCase):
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

    def test_a_package_without_licence_metadata_is_said_so(self):
        code, _, err = self.run_main([package("a")])
        self.assertEqual((code, err), (1, "a: no licence metadata\n"))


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

    def test_every_mutant_still_applies_to_the_source_exactly_once(self):
        for mutant in sim_mutants.MUTANTS:
            with self.subTest(mutant.what):
                self.assertNotEqual(mutant.old, mutant.new)
                mutant.apply((ROOT / mutant.file).read_text())


class Outcome(unittest.TestCase):
    PANIC = (
        "thread 'main' panicked at crates/sim/src/lib.rs:10:5:\n"
        "assertion failed: pool limit: 3 > 2\n"
    )

    def test_a_clean_run_means_the_mutant_survived(self):
        self.assertEqual(sim_mutants.outcome(0, ""), "SURVIVED")

    def test_a_panic_names_its_reason(self):
        self.assertEqual(sim_mutants.outcome(101, self.PANIC), "caught by pool limit")

    def test_reasons_are_sorted_and_unique(self):
        stderr = (
            "panicked at x\nb reason: 1\npanicked at y\na reason: 2\npanicked at z\nb reason: 3\n"
        )
        self.assertEqual(sim_mutants.panic_reasons(stderr), ["a reason", "b reason"])

    def test_any_failure_counts_as_caught(self):
        # Known gap, pinned until it is fixed: a failure that is not a panic reads as caught, with
        # an empty reason.
        self.assertEqual(sim_mutants.outcome(137, "Killed"), "caught by ")


if __name__ == "__main__":
    unittest.main()
