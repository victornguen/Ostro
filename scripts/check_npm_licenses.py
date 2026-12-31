"""Fails when a package of an npm lockfile is not under an allowed licence.

Reads the lockfiles of the console and of the documentation site, so it needs neither Node nor
installed packages.
"""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).parents[1]
LOCKFILE = ROOT / "ui" / "package-lock.json"
LOCKFILES = (LOCKFILE, ROOT / "website" / "package-lock.json")
# Adding a licence needs the owner's approval. OFL-1.1 is the typeface.
ALLOWED = {
    "MIT",
    "ISC",
    "Apache-2.0",
    "BSD-2-Clause",
    "BSD-3-Clause",
    "MPL-2.0",
    "MIT-0",
    "Unlicense",
    "PSF-2.0",
    "OFL-1.1",
    "0BSD",
    "CC-BY-4.0",
    "BlueOak-1.0.0",
    "Zlib",
    "Unicode-3.0",
}
# Longest licence text shown for a rejected package.
SHOWN_LENGTH = 80


# A reader of SPDX expressions. Each step consumes what it reads from the front of the tokens.
def take(tokens: list[str], token: str) -> bool:
    if tokens[:1] != [token]:
        return False
    del tokens[0]
    return True


def either(tokens: list[str]) -> bool:
    result = both(tokens)
    while take(tokens, "OR"):
        result = both(tokens) or result  # the side is read even when the answer is already known
    return result


def both(tokens: list[str]) -> bool:
    result = one(tokens)
    while take(tokens, "AND"):
        result = one(tokens) and result
    return result


def one(tokens: list[str]) -> bool:
    if take(tokens, "("):
        result = either(tokens)
        if not take(tokens, ")"):
            raise ValueError
        return result
    if not tokens or tokens[0] in {")", "AND", "OR"}:
        raise ValueError
    return tokens.pop(0) in ALLOWED


def allowed(expression: str) -> bool:
    """AND binds tighter than OR, AND needs every side and OR one.

    What cannot be read is refused, `WITH` included.
    """
    tokens = re.findall(r"[()]|[^\s()]+", expression)
    try:
        return either(tokens) and not tokens
    except ValueError:
        return False


def main(lockfile: Path = LOCKFILE) -> int:
    entries = json.loads(lockfile.read_text(encoding="utf-8")).get("packages", {})
    # The entry with the empty path is the project itself. A link has no licence of its own: what it
    # points at is an entry too, and is checked there.
    packages = sorted(
        (path, entry) for path, entry in entries.items() if path and not entry.get("link")
    )
    if not packages:
        print(f"{lockfile.name}: no packages to check", file=sys.stderr)
        return 1
    rejected = 0
    for path, entry in packages:
        licence = entry.get("license")
        text = licence if isinstance(licence, str) else ""
        if not allowed(text):
            rejected += 1
            name = path.rpartition("node_modules/")[2]
            shown = text[:SHOWN_LENGTH] or "no licence metadata"
            print(f"{name}@{entry.get('version', '?')}: {shown}", file=sys.stderr)
    print(f"{len(packages)} packages checked, {rejected} rejected")
    return 1 if rejected else 0


if __name__ == "__main__":
    sys.exit(max(main(lockfile) for lockfile in LOCKFILES))
