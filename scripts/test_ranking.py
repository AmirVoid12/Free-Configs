import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ranking as r

def m(**k):
    d = dict(latency_ms=200, jitter_ms=20, down_kbps=3000, up_kbps=1000, stability=0.9, link="x")
    d.update(k); return d

assert abs(sum(r.WEIGHTS.values()) - 1) < 1e-9
st = {}
out = r.rank([m(link="slowdown", down_kbps=400), m(link="noup", up_kbps=100), m(link="slow", latency_ms=2000),
              m(link="jit", jitter_ms=900), m(link="nodata", down_kbps=None), m(link="ok")], st)
assert [x["link"] for x in out] == ["ok"] and st["below_download_floor"] == 2, st
# great download, near-floor upload must not rank first
a = m(link="dl", down_kbps=20000, up_kbps=210, stability=0.5)
b = m(link="bal", down_kbps=8000, up_kbps=3000, stability=0.9)
assert r.rank([a, b])[0]["link"] == "bal"
# ordering: more stable and faster wins; tie broken by stability then latency
x = m(link="x", stability=0.95); y = m(link="y", stability=0.80)
assert [n["link"] for n in r.rank([y, x])] == ["x", "y"]
t1 = m(link="t1", latency_ms=300); t2 = m(link="t2", latency_ms=300, stability=0.9)
assert len(r.rank([t1, t2])) == 2 and r.rank([]) == []
print("ranking: all checks passed")
