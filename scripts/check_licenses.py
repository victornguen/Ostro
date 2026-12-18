"""Fails when an installed Python package is not under an allowed licence.

Run in the project environment.
"""

import re
import sys
from collections.abc import Iterable
from importlib.metadata import Distribution, PackageMetadata, distributions

# Adding a licence needs the owner's approval: docs/adr/0001-licences.md.
ALLOWED = {
    "Apache-2.0",
    "MIT",
    "BSD-2-Clause",
    "BSD-3-Clause",
    "ISC",
    "PostgreSQL",
    "MPL-2.0",
    "Artistic",
    "PSF-2.0",
    "Unlicense",
    "MIT-0",  # only in the Task SDK's own dependencies
}
# Free-text names used by packages that do not publish an SPDX expression.
ALIASES = {
    "apache software license": "Apache-2.0",
    "apache 2.0": "Apache-2.0",
    "apache license 2.0": "Apache-2.0",
    "apache license, version 2.0": "Apache-2.0",
    "mit license": "MIT",
    "bsd license": "BSD-3-Clause",
    "bsd": "BSD-3-Clause",
    "isc license (iscl)": "ISC",
    "mozilla public license 2.0 (mpl 2.0)": "MPL-2.0",
    "artistic license": "Artistic",
    "python software foundation license": "PSF-2.0",
    "the unlicense (unlicense)": "Unlicense",
}
# Dual-licensed packages whose metadata does not say so. The value is the licence we take them
# under.
CHOSEN = {"text-unidecode": "Artistic"}
# Longest licence text shown for a rejected package.
SHOWN_LENGTH = 80


def allowed(expression: str) -> bool:
    """SPDX rules: one side of OR is enough, AND needs all.

    Parentheses are not used by any package so far.
    """
    if "(" in expression or " WITH " in expression:
        return False
    return any(
        all(term.strip() in ALLOWED for term in option.split(" AND "))
        for option in expression.split(" OR ")
    )


def licence(metadata: PackageMetadata) -> str:
    if expression := metadata.get("License-Expression"):
        return expression
    classifiers = metadata.get_all("Classifier") or []
    names = [
        classifier.split(" :: ")[-1]
        for classifier in classifiers
        if classifier.startswith("License :: ")
    ]
    names = [name for name in names if name != "OSI Approved"] or [
        (metadata.get("License") or "").strip()
    ]
    # Classifiers do not say whether several licences are a choice or a sum, so all must be allowed.
    return " AND ".join(ALIASES.get(name.lower(), name) for name in names)


def normalise(name: str) -> str:
    """The form of a package name that PEP 503 makes comparable."""
    return re.sub(r"[-_.]+", "-", name).lower()


def licences_by_package(installed: Iterable[Distribution]) -> dict[str, str]:
    packages = {normalise(dist.metadata["Name"]): licence(dist.metadata) for dist in installed}
    packages |= {name: text for name, text in CHOSEN.items() if name in packages}
    return packages


def main() -> int:
    packages = licences_by_package(distributions())
    rejected = {name: text for name, text in sorted(packages.items()) if not allowed(text)}
    for name, text in rejected.items():
        print(f"{name}: {text[:SHOWN_LENGTH] or 'no licence metadata'}", file=sys.stderr)
    print(f"{len(packages)} packages checked, {len(rejected)} rejected")
    return 1 if rejected else 0


if __name__ == "__main__":
    sys.exit(main())
