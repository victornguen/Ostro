"""Fails when an installed Python package is not under an allowed licence. Run in the project environment."""

import re
import sys
from importlib.metadata import distributions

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
# Dual-licensed packages whose metadata does not say so. The value is the licence we take them under.
CHOSEN = {"text-unidecode": "Artistic"}


def allowed(expression):
    """SPDX rules: one side of OR is enough, AND needs all. Parentheses are not used by any package so far."""
    if "(" in expression or " WITH " in expression:
        return False
    return any(
        all(term.strip() in ALLOWED for term in option.split(" AND "))
        for option in expression.split(" OR ")
    )


def licence(metadata):
    if expression := metadata.get("License-Expression"):
        return expression
    names = [
        c.split(" :: ")[-1]
        for c in metadata.get_all("Classifier") or []
        if c.startswith("License :: ")
    ]
    names = [n for n in names if n != "OSI Approved"] or [(metadata.get("License") or "").strip()]
    # Classifiers do not say whether several licences are a choice or a sum, so all must be allowed.
    return " AND ".join(ALIASES.get(n.lower(), n) for n in names)


def main():
    packages = {
        re.sub(r"[-_.]+", "-", d.metadata["Name"]).lower(): licence(d.metadata)
        for d in distributions()
    }
    packages |= {name: text for name, text in CHOSEN.items() if name in packages}
    rejected = {name: text for name, text in sorted(packages.items()) if not allowed(text)}
    for name, text in rejected.items():
        print(f"{name}: {text[:80] or 'no licence metadata'}", file=sys.stderr)
    print(f"{len(packages)} packages checked, {len(rejected)} rejected")
    return bool(rejected)


if __name__ == "__main__":
    assert allowed("MIT") and allowed("GPL-2.0 OR MIT") and allowed("MIT AND PSF-2.0")
    assert not allowed("GPL-2.0") and not allowed("MIT AND GPL-2.0") and not allowed("")
    sys.exit(main())
