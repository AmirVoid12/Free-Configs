"""Source-balanced sampling of the node pool (TASK 2).

The health check can only afford ``MAX_NODES_TO_TEST`` nodes. Keeping the first
N in input order lets one huge upstream list push every small source out of the
run. This module instead splits the budget between sources:

* every source gets a minimum share, so a new or small source is always tried;
* the rest is shared in proportion to each source's historical yield (the
  fraction of the nodes it gave that survived to the final list), smoothed with
  a prior so a source with no history looks average rather than worthless;
* a source whose yield has been about zero for ``DEMOTE_AFTER_RUNS`` runs in a
  row is demoted to a tiny sample, and given one full retry about every
  ``RETRY_DAYS`` days in case it recovered.

History lives in ``data/sources.json``. Nothing here ever edits or deletes
entries of ``sources.txt``, and entries in the history file are never removed
(only each source's list of runs is trimmed to the last ``HISTORY_RUNS``).
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

STATS_FILE = os.path.join("data", "sources.json")

HISTORY_RUNS = int(os.environ.get("SAMPLING_HISTORY_RUNS", "30"))   # runs kept per source
DEMOTE_AFTER_RUNS = 10          # consecutive zero-yield runs before demotion
YIELD_EPSILON = 0.0005          # at or below this a run counts as "about 0"
DEMOTED_SAMPLE = 20             # nodes a demoted source may still contribute
RETRY_DAYS = 7                  # a demoted source gets a full try this often
MIN_SHARE_FRACTION = 0.05       # of the cap, guaranteed to each source
MIN_SHARE_ABSOLUTE = 20         # ... but never fewer than this (cap permitting)
PRIOR_GIVEN = 500               # smoothing: a source starts as if it had given
PRIOR_PASSED = 10               # 500 nodes of which 10 passed (2% yield)

_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def _stamp(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime(_TIME_FORMAT)


def _parse_stamp(text: str) -> datetime | None:
    try:
        return datetime.strptime(text, _TIME_FORMAT).replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


# -- persistence ------------------------------------------------------------

def load(path: str) -> dict:
    """Read the history file; a missing or corrupt file is simply no history."""
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return {"version": 1, "sources": {}}
    if not isinstance(data, dict) or not isinstance(data.get("sources"), dict):
        return {"version": 1, "sources": {}}
    return data


def save(path: str, stats: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    temporary = path + ".tmp"
    with open(temporary, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(stats, handle, indent=2, sort_keys=True, ensure_ascii=False)
        handle.write("\n")
    os.replace(temporary, path)


def _runs(stats: dict, url: str) -> list[dict]:
    entry = stats.get("sources", {}).get(url)
    if not isinstance(entry, dict):
        return []
    runs = entry.get("runs")
    if not isinstance(runs, list):
        return []
    return [
        run for run in runs
        if isinstance(run, dict) and isinstance(run.get("given"), int) and isinstance(run.get("passed"), int)
    ]


# -- per-source verdicts ----------------------------------------------------

def smoothed_yield(stats: dict, url: str) -> float:
    """Historical share of given nodes that passed, pulled toward the prior."""
    runs = _runs(stats, url)
    given = sum(run["given"] for run in runs)
    passed = sum(run["passed"] for run in runs)
    return (passed + PRIOR_PASSED) / (given + PRIOR_GIVEN)


def is_demoted(stats: dict, url: str) -> bool:
    """True when the last DEMOTE_AFTER_RUNS runs that gave nodes all yielded
    about nothing. Runs that gave no nodes (fetch failed) say nothing about
    quality and are ignored."""
    informative = [run for run in _runs(stats, url) if run["given"] > 0]
    recent = informative[-DEMOTE_AFTER_RUNS:]
    if len(recent) < DEMOTE_AFTER_RUNS:
        return False
    return all(run["passed"] / run["given"] <= YIELD_EPSILON for run in recent)


def retry_due(stats: dict, url: str, now: datetime) -> bool:
    """A demoted source is retried in full once RETRY_DAYS have passed since
    its last full try (or if it never had one recorded)."""
    entry = stats.get("sources", {}).get(url)
    last = _parse_stamp(entry.get("last_full")) if isinstance(entry, dict) else None
    return last is None or now - last >= timedelta(days=RETRY_DAYS)


# -- allocation -------------------------------------------------------------

def _share_out(budget: int, capacity: dict[str, int], weight: dict[str, float]) -> dict[str, int]:
    """Split ``budget`` over the keys in proportion to ``weight`` without giving
    any key more than its capacity; what a capped key cannot take is passed to
    the others. Integer-exact and deterministic (largest remainder, key order)."""
    given = {key: 0 for key in capacity}
    active = [key for key in capacity if capacity[key] > 0]
    remaining = budget
    while remaining > 0 and active:
        total = sum(weight[key] for key in active)
        quota = {key: remaining * weight[key] / total for key in active}
        capped = [key for key in active if quota[key] >= capacity[key] - given[key]]
        if capped:
            for key in capped:
                take = capacity[key] - given[key]
                given[key] += take
                remaining -= take
                active.remove(key)
            continue
        floors = {key: int(quota[key]) for key in active}
        leftover = remaining - sum(floors.values())
        by_fraction = sorted(active, key=lambda key: (-(quota[key] - floors[key]), key))
        for key in active:
            given[key] += floors[key]
        for key in by_fraction[:leftover]:
            given[key] += 1
        remaining = 0
    return given


def allocate(sizes: dict[str, int], limit: int, stats: dict, now: datetime) -> tuple[dict[str, int], dict[str, str]]:
    """Decide how many nodes each source may contribute.

    Returns (counts, modes); mode is "full" or "tiny" (demoted, not yet due).
    """
    modes: dict[str, str] = {}
    capacity: dict[str, int] = {}
    for url, size in sizes.items():
        if is_demoted(stats, url) and not retry_due(stats, url, now):
            modes[url] = "tiny"
            capacity[url] = min(size, DEMOTED_SAMPLE)
        else:
            modes[url] = "full"
            capacity[url] = size

    counts = {url: 0 for url in sizes}
    budget = limit

    # Demoted sources are tried first, but never at the expense of more than a
    # tenth of the budget.
    tiny = [url for url in sizes if modes[url] == "tiny"]
    if tiny:
        tiny_budget = max(len(tiny), limit // 10)
        tiny_weight = {url: 1.0 for url in tiny}
        for url, count in _share_out(min(tiny_budget, budget), {u: capacity[u] for u in tiny}, tiny_weight).items():
            counts[url] = count
            budget -= count

    full = [url for url in sizes if modes[url] == "full"]
    if full and budget > 0:
        floor_each = min(max(MIN_SHARE_ABSOLUTE, int(limit * MIN_SHARE_FRACTION)), budget // len(full))
        for url in full:
            counts[url] = min(capacity[url], floor_each)
        budget -= sum(counts[url] for url in full)
        weight = {url: smoothed_yield(stats, url) for url in full}
        spare = {url: capacity[url] - counts[url] for url in full}
        for url, extra in _share_out(budget, spare, weight).items():
            counts[url] += extra
    return counts, modes


def _take_first(items: list, count: int) -> list:
    """The first ``count`` items: within one source the upstream order is kept,
    which makes the choice deterministic."""
    return list(items[:count])


def sample(nodes: list, limit: int, stats: dict | None = None, now: datetime | None = None) -> tuple[list, dict]:
    """Trim ``nodes`` to ``limit``, balanced across ``node.source_url``.

    Returns (selected, report). The selection keeps input order. A pool at or
    under the limit is returned untouched (same list object). The report maps
    each source to {"available", "given", "mode"}.
    """
    stats = stats if stats is not None else {"version": 1, "sources": {}}
    now = now or datetime.now(timezone.utc)

    by_source: dict[str, list[int]] = {}
    for position, node in enumerate(nodes):
        by_source.setdefault(getattr(node, "source_url", ""), []).append(position)

    if len(nodes) <= limit:
        report = {url: {"available": len(p), "given": len(p), "mode": "full"} for url, p in by_source.items()}
        return nodes, report

    counts, modes = allocate({url: len(p) for url, p in by_source.items()}, limit, stats, now)
    chosen: set[int] = set()
    for url, positions in by_source.items():
        chosen.update(_take_first(positions, counts[url]))
    selected = [node for position, node in enumerate(nodes) if position in chosen]
    report = {
        url: {"available": len(by_source[url]), "given": counts[url], "mode": modes[url]}
        for url in by_source
    }
    return selected, report


# -- recording --------------------------------------------------------------

def record_run(stats: dict, given: dict[str, int], passed: dict[str, int],
               tiny: set[str], now: datetime | None = None) -> dict:
    """Append this run's (given, passed) for every source that gave nodes.

    ``given`` counts the nodes the funnel actually saw, ``passed`` those that
    reached the final list. Sources that gave nothing are left untouched. A
    source not in ``tiny`` was tried in full, which refreshes its retry clock.
    """
    now = now or datetime.now(timezone.utc)
    sources = stats.setdefault("sources", {})
    for url, count in given.items():
        if count <= 0:
            continue
        entry = sources.setdefault(url, {})
        runs = entry.get("runs") if isinstance(entry.get("runs"), list) else []
        runs.append({"t": _stamp(now), "given": int(count), "passed": int(passed.get(url, 0))})
        entry["runs"] = runs[-HISTORY_RUNS:]
        if url not in tiny:
            entry["last_full"] = _stamp(now)
    stats["version"] = 1
    return stats
