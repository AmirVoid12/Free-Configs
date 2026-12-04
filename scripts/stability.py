"""How reliably a node has passed the health check across past builds.

data/stability.json keeps, per node, the outcome of its last WINDOW builds.
Only a hash of the node is stored.
"""

from __future__ import annotations

import hashlib
import json
import os

WINDOW = 14          # builds remembered per node
STABLE_RUNS = 3      # builds needed before a node can be called stable
STABLE_RATIO = 0.8


def key(node) -> str:
    return hashlib.sha256(repr(node.identity()).encode()).hexdigest()[:20]


def load(path: str) -> dict[str, str]:
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def update(history: dict[str, str], tested: list, healthy: list) -> dict[str, str]:
    """A new history: "1" appended for a pass, "0" for a miss. A node that never
    passed, or has not passed in WINDOW builds, is not kept."""
    passed = {key(node) for node in healthy}
    known = set(history) | passed
    result = {k: v for k, v in history.items()}
    for k in {key(node) for node in tested} | set(history):
        if k in known:
            result[k] = (result.get(k, "") + ("1" if k in passed else "0"))[-WINDOW:]
    return {k: v for k, v in sorted(result.items()) if "1" in v}


def score(history: dict[str, str], node) -> float:
    runs = history.get(key(node), "")
    return (runs.count("1") + 1) / (len(runs) + 2)


def is_stable(history: dict[str, str], node) -> bool:
    runs = history.get(key(node), "")
    return len(runs) >= STABLE_RUNS and runs.count("1") / len(runs) >= STABLE_RATIO


def save(path: str, history: dict[str, str]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(history, handle, indent=0)
        handle.write("\n")
