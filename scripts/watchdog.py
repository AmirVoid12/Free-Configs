"""Watchdog: re-check PUBLISHED configs and drop dead ones without a full scan.

Runs on GitHub Actions on a short schedule (see .github/workflows/watchdog.yml).
Links that fail the health check are removed from every published list; the
base64 twins are regenerated. Safety: nothing is written if too few links
survive (a broken network must not wipe a good list).
"""
from __future__ import annotations

import base64
import glob
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

MIN_SURVIVE_RATIO = float(os.environ.get("WATCHDOG_MIN_SURVIVE", "0.5"))
MIN_KEEP = int(os.environ.get("WATCHDOG_MIN_KEEP", "10"))
LIST_FILES = ["configs.txt", "configs_plain.txt"] + sorted(glob.glob("countries/**/*.txt", recursive=True))
LINK_PREFIXES = ("vless://", "vmess://", "trojan://", "ss://")


def links_in(text: str) -> list[str]:
    return [l.strip() for l in text.splitlines() if l.strip().startswith(LINK_PREFIXES)]


def prune_text(text: str, dead: set[str]) -> str:
    """Remove dead link lines, keep headers and comments."""
    keep = [l for l in text.splitlines() if l.strip() not in dead]
    return "\n".join(keep) + ("\n" if text.endswith("\n") else "")


def decide(checked: list[str], alive: set[str]) -> set[str] | None:
    """Dead set to remove, or None when removal is unsafe."""
    dead = {l for l in checked if l not in alive}
    survivors = len(checked) - len(dead)
    if not dead:
        return set()
    if survivors < MIN_KEEP or survivors / max(len(checked), 1) < MIN_SURVIVE_RATIO:
        return None
    return dead


def main() -> int:
    import build
    import healthcheck
    from nodes import parse_line

    xray = build.locate_xray()
    with open("configs.txt", encoding="utf-8") as fh:
        checked = links_in(fh.read())
    pairs = [(parse_line(l), l) for l in checked]
    pairs = [(n, l) for n, l in pairs if n]
    nodes = [n for n, _ in pairs]
    healthy = healthcheck.check(xray, nodes, {}, rounds=1)
    alive = {n.to_link() for n in healthy}
    by_link = {n.to_link(): l for n, l in pairs}
    alive = {by_link.get(a, a) for a in alive}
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
    print(f"watchdog: removed {len(dead)} dead configs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
