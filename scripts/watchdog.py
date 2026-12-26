"""Watchdog: re-check PUBLISHED configs and drop dead ones without a full scan.

Runs on GitHub Actions on a short schedule (see .github/workflows/watchdog.yml).
Links that fail the health check are removed from every published list; the
base64 twins are regenerated. Safety: nothing is written if too few links
survive (a broken network must not wipe a good list).
"""
from __future__ import annotations

import base64
import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

MIN_SURVIVE_RATIO = float(os.environ.get("WATCHDOG_MIN_SURVIVE", "0.5"))
MIN_KEEP = int(os.environ.get("WATCHDOG_MIN_KEEP", "10"))
LIST_FILES = ["configs.txt", "configs_plain.txt", "stable.txt"] + sorted(glob.glob("countries/**/*.txt", recursive=True))
LINK_PREFIXES = ("vless://", "vmess://", "trojan://", "ss://")


def links_in(text: str) -> list[str]:
    return [l.strip() for l in text.splitlines() if l.strip().startswith(LINK_PREFIXES)]


def prune_text(text: str, dead: set[str]) -> str:
    """Remove dead link lines, keep headers and comments.

    The lists put one blank line between two links and none elsewhere. Dropping
    a link must not leave its separator behind, or blank lines pile up with
    every run, so a blank line is kept only when it follows a link."""
    out: list[str] = []
    for line in text.splitlines():
        if line.strip() in dead:
            continue
        if not line.strip() and not (out and out[-1].strip().startswith(LINK_PREFIXES)):
            continue
        out.append(line)
    while out and not out[-1].strip():
        out.pop()
    return "\n".join(out) + "\n"


def decide(checked: list[str], alive: set[str]) -> set[str] | None:
    """Dead set to remove, or None when removal is unsafe."""
    dead = {l for l in checked if l not in alive}
    survivors = len(checked) - len(dead)
    if not dead:
        return set()
    if survivors < min(MIN_KEEP, max(len(checked) // 2, 1)) or survivors / max(len(checked), 1) < MIN_SURVIVE_RATIO:
        return None
    return dead


def refresh_index(path: str = "countries/index.json") -> None:
    """Keep the per-country counts true after lines were removed."""
    if not os.path.isfile(path):
        return
    with open(path, encoding="utf-8") as fh:
        index = json.load(fh)
    for entry in index["countries"]:
        count = 0
        for name in glob.glob(f"countries/*/{entry['code']}.txt"):
            with open(name, encoding="utf-8") as fh:
                count += len(links_in(fh.read()))
        entry["nodes"] = entry["configs"] = count
    index["countries"] = [e for e in index["countries"] if e["configs"]]
    index["total_configs"] = sum(e["configs"] for e in index["countries"])
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(json.dumps(index, ensure_ascii=False, indent=2) + "\n")


def main() -> int:
    import build
    import healthcheck
    from nodes import parse_line

    xray = build.locate_xray()
    # The special and the plain list hold different lines for the same servers,
    # and a line is only removed when that exact line was found dead.
    checked: list[str] = []
    for path in ("configs.txt", "configs_plain.txt"):
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as fh:
                checked.extend(links_in(fh.read()))
    # A line we cannot parse cannot be tested, so it is never called dead.
    pairs = [(n, l) for n, l in ((parse_line(l), l) for l in dict.fromkeys(checked)) if n]
    checked = [l for _, l in pairs]
    if not checked:
        print("watchdog: nothing to check")
        return 0

    def passing(group):
        healthy = {id(n) for n in healthcheck.check(xray, [n for n, _ in group], {}, rounds=1)}
        return {l for n, l in group if id(n) in healthy}

    alive = passing(pairs)
    # One miss is often just flakiness: only a second miss removes a config.
    suspects = [(n, l) for n, l in pairs if l not in alive]
    if suspects and alive:
        alive |= passing(suspects)
    dead = decide(checked, alive)
    if dead is None:
        print("watchdog: too few survivors, leaving files untouched")
        return 1
    if not dead:
        print("watchdog: nothing to remove")
        return 0
    for path in LIST_FILES:
        if not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8") as fh:
            text = fh.read()
        new = prune_text(text, dead)
        if new != text:
            with open(path, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(new)
            twin = path.replace(".txt", "_base64.txt")
            if path in ("configs.txt", "configs_plain.txt") and os.path.isfile(twin):
                with open(twin, "w", encoding="utf-8", newline="\n") as fh:
                    fh.write(base64.b64encode(new.encode()).decode())
    refresh_index()
    print(f"watchdog: removed {len(dead)} dead configs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
