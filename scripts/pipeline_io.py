"""Stable JSON schema for passing data between pipeline jobs (prepare -> scan -> publish).

shard file  : {"schema": 2, "shard": i, "total": K, "nodes": [NODE, ...]}
result file : {"schema": 2, "shard": i, "ok": bool, "tested": int, "measured": bool,
               "tested_links": [str], "results": [RESULT, ...]}

NODE   = {"link": str, "behind_cf": bool, "cf_unknown": bool, "source_url": str}
RESULT = NODE + {"latency_ms": int|None, "jitter_ms": float, "down_kbps": int,
                 "up_kbps": int, "country": str, "city": str}

One module owns the schema so the three jobs cannot drift apart.
"""
from __future__ import annotations

import json

SCHEMA = 2
NODE_KEYS = ("link", "behind_cf", "cf_unknown", "source_url")
QUALITY_KEYS = ("latency_ms", "jitter_ms", "down_kbps", "up_kbps", "country", "city")
RESULT_KEYS = NODE_KEYS + QUALITY_KEYS


def node_record(node) -> dict:
    """The part of a Node that must survive a trip between jobs."""
    return {
        "link": node.to_link(),
        "behind_cf": bool(getattr(node, "behind_cf", True)),
        "cf_unknown": bool(getattr(node, "cf_unknown", False)),
        "source_url": getattr(node, "source_url", "") or "",
    }


def node_from_record(record: dict):
    """Rebuild a Node from a record; None if the link no longer parses."""
    from nodes import parse_line

    node = parse_line(record["link"])
    if node is None:
        return None
    node.behind_cf = bool(record.get("behind_cf", True))
    node.cf_unknown = bool(record.get("cf_unknown", False))
    node.source_url = record.get("source_url", "") or ""
    if record.get("latency_ms") is not None:
        node.latency_ms = record["latency_ms"]
    return node


def split_shards(records: list[dict], count: int) -> list[dict]:
    """Deterministic round-robin split into ``count`` shards (empty shards kept)."""
    count = max(1, count)
    return [{"schema": SCHEMA, "shard": i, "total": count, "nodes": records[i::count]}
            for i in range(count)]


def make_result(shard: int, results: list[dict], ok: bool = True, tested_links: list[str] = (),
                measured: bool = True) -> dict:
    rows = [{k: r.get(k) for k in RESULT_KEYS} for r in results]
    return {"schema": SCHEMA, "shard": shard, "ok": ok, "tested": len(tested_links),
            "measured": measured, "tested_links": list(tested_links), "results": rows}


def validate(doc: dict) -> None:
    if doc.get("schema") != SCHEMA:
        raise ValueError(f"unsupported schema {doc.get('schema')!r}")
    if "shard" not in doc:
        raise ValueError("missing shard id")


def merge_results(docs: list[dict], min_ok_ratio: float = 0.5,
                  total: int | None = None) -> tuple[list[dict], dict]:
    """Merge shard results in a deterministic order (link), whatever order the
    shards arrive in. A failed or invalid shard is recorded, not fatal; raises
    only when fewer than ``min_ok_ratio`` of the expected shards succeeded."""
    good, failed = [], []
    for d in docs:
        try:
            validate(d)
            (good if d.get("ok") else failed).append(d)
        except ValueError:
            failed.append(d)
    expected = total if total is not None else len(docs)
    if expected and len(good) / expected < min_ok_ratio:
        raise RuntimeError(f"only {len(good)}/{expected} shards succeeded")
    rows = [r for d in good for r in d["results"]]
    rows.sort(key=lambda r: r["link"])
    info = {
        "shards_ok": len(good),
        "shards_failed": sorted(d.get("shard") for d in failed if d.get("shard") is not None),
        "tested": sum(d.get("tested", 0) for d in good),
        "tested_links": sorted(l for d in good for l in d.get("tested_links", [])),
        "measured": all(d.get("measured", True) for d in good) if good else False,
    }
    return rows, info


def dump(doc: dict, path: str) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, sort_keys=True)


def load(path: str) -> dict:
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)
