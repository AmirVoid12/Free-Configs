"""Quality floors and composite ranking for measured nodes (TASK 5).

A measurement is a dict: latency_ms (median), jitter_ms (stdev), down_kbps,
up_kbps, stability (0..1). Tests run on GitHub servers outside Iran, so
measured upload does not equal Iranian-ISP upload.
"""
from __future__ import annotations

import os

# Weights of the composite score; they must sum to 1 (iran bonus is optional, off by default).
WEIGHTS = {"stability": 0.30, "down": 0.25, "up": 0.25, "latency": 0.10, "jitter": 0.10}
IRAN_BONUS = float(os.environ.get("IRAN_BONUS_WEIGHT", "0"))   # 0 = off


def _env(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


MIN_DOWN_KBPS = _env("MIN_DOWN_KBPS", 1500)
MIN_UP_KBPS = _env("MIN_UP_KBPS", 500)
MAX_LATENCY_MS = _env("MAX_LATENCY_MS", 1000)
MAX_JITTER_RATIO = _env("MAX_JITTER_RATIO", 0.6)    # jitter / latency


def floor_problem(m: dict) -> str | None:
    """Why a measurement is under a hard floor, or None. Missing values fail."""
    if (m.get("down_kbps") or 0) < MIN_DOWN_KBPS:
        return "below_download_floor"
    if (m.get("up_kbps") or 0) < MIN_UP_KBPS:
        return "below_upload_floor"
    lat = m.get("latency_ms")
    if lat is None or lat > MAX_LATENCY_MS:
        return "above_latency_ceiling"
    if (m.get("jitter_ms") or 0) > MAX_JITTER_RATIO * max(lat, 1):
        return "jitter_too_high"
    return None


def _norm(values: list[float], higher_better: bool) -> list[float]:
    lo, hi = min(values), max(values)
    if hi == lo:
        return [1.0] * len(values)
    return [((v - lo) / (hi - lo)) if higher_better else ((hi - v) / (hi - lo)) for v in values]


def rank(measurements: list[dict], stats: dict | None = None) -> list[dict]:
    """Drop nodes under a floor, score the rest (normalised within this run),
    return best first; ties by stability then latency. Adds ``score``."""
    counts = stats if stats is not None else {}
    kept = []
    for m in measurements:
        problem = floor_problem(m)
        if problem:
            counts[problem] = counts.get(problem, 0) + 1
        else:
            kept.append(dict(m))
    if not kept:
        return []
    cols = {
        "stability": _norm([m.get("stability") or 0 for m in kept], True),
        "down": _norm([m["down_kbps"] for m in kept], True),
        "up": _norm([m["up_kbps"] for m in kept], True),
        "latency": _norm([m["latency_ms"] for m in kept], False),
        "jitter": _norm([m.get("jitter_ms") or 0 for m in kept], False),
    }
    for i, m in enumerate(kept):
        m["score"] = sum(WEIGHTS[k] * cols[k][i] for k in WEIGHTS)
        if IRAN_BONUS and m.get("iran_ok"):
            m["score"] += IRAN_BONUS
    kept.sort(key=lambda m: (-m["score"], -(m.get("stability") or 0), m["latency_ms"]))
    counts["ranked"] = len(kept)
    return kept


# -- helpers that connect the ranking to the pipeline ----------------------

def iran_key(node) -> tuple:
    """Best-effort identity that survives finalise(): the address and port are
    rewritten there, the credentials, host and path are not."""
    params = {k.lower(): v for k, v in node.params.items()}
    return (node.scheme, node.uid, params.get("host", "").lower(), params.get("path", ""))


def load_iran_keys(directory: str) -> set:
    """Keys of every config listed in iran/<ISP>.txt (written by scripts/iran_test.py)."""
    from glob import glob
    from nodes import parse_line

    keys = set()
    for path in sorted(glob(os.path.join(directory, "*.txt"))):
        try:
            with open(path, encoding="utf-8") as handle:
                for line in handle:
                    node = parse_line(line.strip()) if line.strip() and not line.startswith("#") else None
                    if node is not None:
                        keys.add(iran_key(node))
        except OSError:
            continue
    return keys
