"""Stable JSON schema for passing data between pipeline jobs (prepare -> scan -> publish).

shard file   : {"schema": 1, "shard": i, "total": K, "nodes": [{"link": str, "behind_cf": bool}]}
result file  : {"schema": 1, "shard": i, "ok": bool, "results": [{"link": str, "latency_ms": int|None,
                "country": str, "city": str, "speed": float|None, "upload": float|None}]}
"""
from __future__ import annotations

import json

SCHEMA = 1
RESULT_KEYS = ("link", "latency_ms", "country", "city", "speed", "upload")


def split_shards(links: list[str], count: int) -> list[dict]:
    """Deterministic round-robin split into ``count`` shards (empty shards kept)."""
    count = max(1, count)
    return [{"schema": SCHEMA, "shard": i, "total": count,
             "nodes": [{"link": l} for l in links[i::count]]} for i in range(count)]


def make_result(shard: int, results: list[dict], ok: bool = True) -> dict:
    rows = [{k: r.get(k) for k in RESULT_KEYS} for r in results]
    return {"schema": SCHEMA, "shard": shard, "ok": ok, "results": rows}


def validate(doc: dict) -> None:
    if doc.get("schema") != SCHEMA:
        raise ValueError(f"unsupported schema {doc.get('schema')!r}")
    if "shard" not in doc:
        raise ValueError("missing shard id")


def merge_results(docs: list[dict], min_ok_ratio: float = 0.5, total: int | None = None) -> tuple[list[dict], dict]:
    """Merge shard results, fastest first (None latency last, link as tiebreak).

    A failed or invalid shard is recorded, not fatal; raises only when fewer
    than ``min_ok_ratio`` of the expected shards succeeded.
    """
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
    rows.sort(key=lambda r: (r["latency_ms"] is None, r["latency_ms"] or 0, r["link"]))
    return rows, {"shards_ok": len(good), "shards_failed": [d.get("shard") for d in failed]}


def dump(doc: dict, path: str) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, sort_keys=True)


def load(path: str) -> dict:
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)
