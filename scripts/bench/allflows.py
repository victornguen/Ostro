"""What the agents import before they fork: the bench's flows and those published while it runs."""

import importlib
from pathlib import Path

for path in sorted(Path(__file__).parent.glob("*.py")):
    if path.stem.startswith(("bench_", "fresh_")):
        importlib.import_module(path.stem)
