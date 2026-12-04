"""Publish safety gates and the per-run report (TASK 1).

A scheduled build must never replace a good published list with a worse one.
``check_gates`` looks at what is *about to* be written and returns the reasons
to refuse; build.py calls it before the first output file is touched, so a
refusal leaves every previously published file exactly as it was.

Gates (every threshold is overridable from the environment):
    MIN_PUBLISHED   fewer configs than this -> refuse            (default 40)
    MIN_COUNTRIES   fewer countries with >= 1 node -> refuse      (default 3)
    SHRINK_RATIO    fewer than this share of the committed
                    configs.txt -> refuse unless FORCE_PUBLISH=1  (default 0.5)
    ad scan         any published line still matching AD_REGEX -> refuse
    MIN_PASS_RATE   health-check pass rate of the whole pool below
                    this -> refuse: Xray or the network is broken,
                    not the pool                                  (default 0.001)

``RunReport`` collects the numbers written to data/run_report.json on every
run, including runs that a gate stops.
"""

from __future__ import annotations

import base64
import binascii
import json
import os
import re
import time
from datetime import datetime, timezone

DEFAULT_MIN_PUBLISHED = 40
DEFAULT_MIN_COUNTRIES = 3
DEFAULT_SHRINK_RATIO = 0.5
DEFAULT_MIN_PASS_RATE = 0.001  # 0.1 %: the real pool passes about 0.3 %, a broken Xray passes about 0

# Advertising: telegram, t.me, tg://, @handle (3+ chars), tg_/tg-/tg prefix
# tokens. TASK 4 widens the cleaning; this is the final safety net the build
# applies to every line it is about to publish, so it is deliberately broad.
AD_REGEX = re.compile(
    r"telegram|t\.me|tg://|@[A-Za-z0-9_]{3,}|(?<![a-z])tg[-_]",
    re.IGNORECASE,
)

# scheme://userinfo@ -- the "@" that separates credentials from the host is
# part of every link and is not an advertising handle.
_USERINFO = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://[^@/?#\s]*@")


def env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


def env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def ad_hits(line: str) -> list[str]:
    """Advertising matches in one published line (header or link)."""
    text = line.strip()
    if not text:
        return []
    if text.startswith("vmess://"):
        body = text[len("vmess://"):].split("#", 1)[0]
        try:
            decoded = base64.b64decode(body + "=" * (-len(body) % 4)).decode("utf-8", "replace")
        except (ValueError, binascii.Error):
            decoded = ""
        text = decoded + " " + (text.split("#", 1)[1] if "#" in text else "")
    else:
        text = _USERINFO.sub("", text, count=1)
    return [m.group(0) for m in AD_REGEX.finditer(text)]


def scan_ads(lines: list[str]) -> list[tuple[str, list[str]]]:
    """(line, matches) for every line that still carries advertising."""
    found = []
    for line in lines:
        hits = ad_hits(line)
        if hits:
            found.append((line, hits))
    return found


def check_gates(
    *,
    links: list[str],
    main_links: list[str],
    codes: list[str],
    unknown_code: str,
    committed_count: int,
    pool_size: int | None,
    pool_passed: int | None,
    header_lines: list[str] = (),
) -> list[str]:
    """Reasons the build must not publish (empty list = all gates pass).

    ``pool_size`` / ``pool_passed`` are the number of nodes the health check
    saw and the number that passed; pass None when the health check was
    skipped (local dry runs), which turns that gate off.
    """
    problems: list[str] = []
    min_published = env_int("MIN_PUBLISHED", DEFAULT_MIN_PUBLISHED)
    min_countries = env_int("MIN_COUNTRIES", DEFAULT_MIN_COUNTRIES)
    ratio = env_float("SHRINK_RATIO", DEFAULT_SHRINK_RATIO)
    min_rate = env_float("MIN_PASS_RATE", DEFAULT_MIN_PASS_RATE)
    force = os.environ.get("FORCE_PUBLISH") == "1"

    if len(links) < min_published:
        problems.append(f"only {len(links)} configs would be published (MIN_PUBLISHED={min_published})")

    countries = {code for code in codes if code and code != unknown_code}
    if len(countries) < min_countries:
        problems.append(f"only {len(countries)} countries have a node (MIN_COUNTRIES={min_countries})")

    if committed_count and not force and len(main_links) < ratio * committed_count:
        problems.append(
            f"{len(main_links)} configs is under {ratio:.0%} of the {committed_count}"
            " currently committed (set FORCE_PUBLISH=1 to override)"
        )

    ads = scan_ads(list(header_lines) + list(links) + list(main_links))
    if ads:
        sample = ", ".join(sorted({hit for _, hits in ads for hit in hits})[:5])
        problems.append(f"{len(ads)} published lines still match the advertising regex ({sample})")

    if pool_size is not None and pool_size > 0:
        rate = (pool_passed or 0) / pool_size
        if rate < min_rate:
            problems.append(
                f"health-check pass rate {rate:.3%} ({pool_passed}/{pool_size}) is under"
                f" {min_rate:.1%}: Xray or the network looks broken, not the pool"
            )
    return problems


class RunReport:
    """Numbers for data/run_report.json: sources, funnel, drops, timings."""

    def __init__(self) -> None:
        self.started = time.perf_counter()
        self.data: dict = {
            "generated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "status": "running",
            "sources": {},
            "funnel": [],
            "dropped": {},
            "countries": {},
            "gates": [],
            "timings_s": {},
        }
        self._marks: dict[str, float] = {}

    def source(self, url: str, lines: int, usable: int, failed: bool = False) -> None:
        self.data["sources"][url] = {"lines": lines, "parsed": usable, "failed": failed}

    def stage(self, name: str, survivors: int) -> None:
        self.data["funnel"].append({"stage": name, "survivors": survivors})

    def begin(self, name: str) -> None:
        self._marks[name] = time.perf_counter()

    def end(self, name: str) -> None:
        if name in self._marks:
            self.data["timings_s"][name] = round(time.perf_counter() - self._marks.pop(name), 2)

    def absorb_counts(self, counts: dict) -> None:
        """Copy every counter the pipeline kept (dropped_*, parsed, ...)."""
        for key, value in counts.items():
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                continue
            if key.startswith(("dropped", "rejected", "converted")) or key.endswith("_dropped"):
                self.data["dropped"][key] = value
            else:
                self.data.setdefault("counters", {})[key] = value

    def set_countries(self, codes: list[str]) -> None:
        tally: dict[str, int] = {}
        for code in codes:
            tally[code] = tally.get(code, 0) + 1
        self.data["countries"] = dict(sorted(tally.items(), key=lambda kv: -kv[1]))

    def finish(self, status: str, problems: list[str] = ()) -> dict:
        self.data["status"] = status
        self.data["gates"] = list(problems)
        self.data["timings_s"]["total"] = round(time.perf_counter() - self.started, 2)
        return self.data

    def write(self, directory: str) -> str:
        """data/run_report.json, written atomically; never raises."""
        path = os.path.join(directory, "data", "run_report.json")
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            temp = path + ".tmp"
            with open(temp, "w", encoding="utf-8", newline="\n") as handle:
                json.dump(self.data, handle, ensure_ascii=False, indent=2)
                handle.write("\n")
            os.replace(temp, path)
        except OSError as error:
            print(f"  ! could not write run report: {error}")
        return path

    def summary(self) -> str:
        d = self.data
        funnel = " > ".join(f"{s['stage']} {s['survivors']}" for s in d["funnel"])
        top = ", ".join(f"{c} {n}" for c, n in list(d["countries"].items())[:6])
        lines = [f"Run report: {d['status']} in {d['timings_s'].get('total', 0)}s"]
        if funnel:
            lines.append(f"  funnel: {funnel}")
        if d["dropped"]:
            worst = sorted(d["dropped"].items(), key=lambda kv: -kv[1])[:4]
            lines.append("  top drops: " + ", ".join(f"{k} {v}" for k, v in worst))
        if top:
            lines.append(f"  countries: {top}")
        for problem in d["gates"]:
            lines.append(f"  GATE: {problem}")
        return "\n".join(lines)
