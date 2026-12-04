import os, random, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pipeline_io as p

links = [f"vless://n{i}" for i in range(103)]
lat = {l: random.Random(l).randint(10, 900) for l in links}
single = sorted(links, key=lambda l: (lat[l], l))
shards = p.split_shards(links, 4)
assert sum(len(s["nodes"]) for s in shards) == 103
results = [p.make_result(s["shard"], [{"link": n["link"], "latency_ms": lat[n["link"]]} for n in s["nodes"]]) for s in shards]
with tempfile.TemporaryDirectory() as d:
    f = os.path.join(d, "r.json"); p.dump(results[0], f); assert p.load(f) == results[0]
rows, info = p.merge_results(results)
assert [r["link"] for r in rows] == single and not info["shards_failed"]
results[1]["ok"] = False
rows, info = p.merge_results(results, total=4)
assert info["shards_failed"] == [1] and len(rows) < 103
results[2]["ok"] = False; results[3]["ok"] = False
try: p.merge_results(results, total=4); raise SystemExit("should fail")
except RuntimeError: pass
try: p.validate({"schema": 9, "shard": 0}); raise SystemExit("bad")
except ValueError: pass
print("pipeline_io: all checks passed")
