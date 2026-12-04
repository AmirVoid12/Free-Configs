"""Rules 14-15: fetch, transform, health-check and publish the subscription.

    python scripts/build.py

Sources come from sources.txt in the repository root, one URL per line. Both
plain-text and base64-encoded subscription lists work; the format is detected.

Environment overrides:
    SOURCE_URLS       one or more URLs (comma- or whitespace-separated),
                      overriding sources.txt. SOURCE_URL is accepted too.
    XRAY_BIN          path to the Xray-core binary (default: search PATH, then bin/xray)
    OUTPUT_DIR        where configs.txt is written (default: repository root)
    SKIP_HEALTHCHECK  set to 1 to skip rule 14, for local dry runs
    HEALTHCHECK_ROUNDS number of independent rounds a node must pass (default 3)
    MAX_NODES_TO_TEST most nodes the health check may test (default 50000)
"""

from __future__ import annotations

import base64
import binascii
import http.client
import json
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import geo  # noqa: E402
import healthcheck  # noqa: E402
import stability  # noqa: E402
import transform  # noqa: E402
from nodes import parse_line  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Change or add sources by editing sources.txt -- one URL per line, no code
# change needed. Used only if that file is missing or has no usable lines.
SOURCES_FILE = os.path.join(REPO_ROOT, "sources.txt")
DEFAULT_SOURCES = (
    "https://raw.githubusercontent.com/0xRadikal/Free-v2ray-Configs/main/verified/configs.txt",
)
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", REPO_ROOT)
OUTPUT_FILE = "configs.txt"
OUTPUT_FILE_BASE64 = "configs_base64.txt"
COUNTRIES_DIR = "countries"
COUNTRIES_INDEX = "index.json"
FAMILIES = ("IPv4", "IPv6")
STABLE_FILE = "stable.txt"
STABILITY_FILE = os.path.join("data", "stability.json")
# Most nodes published per country (and for the unknown group).
MAX_PER_COUNTRY = 20
README_FILES = (("README.md", "en"), ("README.fa.md", "fa"))

# Branding lives in scripts/geo.py (GITHUB_ID, REPO) so there is one place to
# change it.
PROFILE_TITLE = geo.profile_title()
PROFILE_PAGE = f"https://github.com/{geo.REPO}"
# How often a client should re-fetch, in days, matching the workflow's cadence.
UPDATE_INTERVAL_DAYS = 1

FETCH_ATTEMPTS = 4
FETCH_TIMEOUT = 45

# The oldest patterniha/Xray-core release that runs everything the shipped
# variants publish: v26.10.27 added the merge mask and the oob dialMode, and
# v26.6.22 the fragment's lengths/delays arrays. Raise it when a variant comes
# to need something newer -- esr under any fingerprint but unsafe needs
# v26.11.9, and tut on Windows and macOS v26.11.15 -- though CI always runs the
# newest release regardless.
MIN_XRAY_VERSION = "v26.10.27"

# Transient fetch failures worth another attempt. http.client.HTTPException is
# here for IncompleteRead and BadStatusLine, which are not OSError subclasses:
# a truncated response is the most likely partial-data failure, and without it
# the retry loop is bypassed and the error escapes as a traceback.
RETRYABLE_FETCH_ERRORS = (urllib.error.URLError, OSError, http.client.HTTPException)

# An unattended daily job must never publish an empty subscription: if a run
# yields fewer than this, the previous configs.txt is left in place and the
# workflow fails loudly instead.
MIN_HEALTHY_NODES = 1

# Ceiling on how many nodes the health check is allowed to test. The pool grows
# every time a source is added, and the health check is the expensive stage, so
# this is what stops a run from outgrowing the workflow timeout. Nodes beyond
# the cap are discarded before testing, never published untested.
MAX_NODES_TO_TEST = int(os.environ.get("MAX_NODES_TO_TEST", "50000"))


def is_permanent_http_error(error: BaseException) -> bool:
    """True for a client error that will not change on a retry. 408 and 429 are
    excluded: those explicitly mean "try again"."""
    return (
        isinstance(error, urllib.error.HTTPError)
        and 400 <= error.code < 500
        and error.code not in (408, 429)
    )


def load_sources() -> list[str]:
    """Where the upstream lists come from, in order of precedence:
    the SOURCE_URLS/SOURCE_URL environment variables, then sources.txt, then
    the built-in default."""
    from_env = os.environ.get("SOURCE_URLS") or os.environ.get("SOURCE_URL")
    if from_env:
        # Accept commas, whitespace or newlines as separators.
        urls = _clean(from_env.replace(",", "\n").split())
        if urls:
            return urls

    if os.path.exists(SOURCES_FILE):
        # utf-8-sig, not utf-8: Notepad writes a BOM by default, and it would
        # otherwise end up glued to the first URL as ﻿https://...
        with open(SOURCES_FILE, encoding="utf-8-sig") as handle:
            urls = _clean(
                line for line in handle if not line.lstrip().lstrip("﻿").startswith("#")
            )
        if urls:
            return urls

    return list(DEFAULT_SOURCES)


def _clean(lines) -> list[str]:
    """Trim, drop blanks, strip any stray BOM, and drop repeats while keeping
    the original order -- listing a URL twice should not fetch it twice."""
    seen: set[str] = set()
    cleaned: list[str] = []
    for line in lines:
        url = line.strip().lstrip("﻿").strip()
        if url and url not in seen:
            seen.add(url)
            cleaned.append(url)
    return cleaned


def decode_if_base64(text: str) -> str:
    """Many subscription URLs serve the list base64-encoded. Detect that and
    decode, so adding a source does not mean caring which form it uses."""
    # Scan the whole body, not a prefix: a list can open with a long comment
    # header. Base64's alphabet has no ":", so a "://" anywhere proves the
    # body is already plain text.
    if "://" in text:
        return text
    compact = "".join(text.split())
    if not compact:
        return text
    try:
        decoded = base64.b64decode(compact + "=" * (-len(compact) % 4), validate=False)
    except (ValueError, binascii.Error):
        return text
    candidate = decoded.decode("utf-8", "replace")
    return candidate if "://" in candidate else text


def fetch_all(urls: list[str]) -> tuple[list[str], list[str]]:
    """Fetch every source and return (lines, failed_urls).

    A source that fails does not sink the build -- the others still publish --
    but it is reported, and main() stops if every source failed.
    """
    lines: list[str] = []
    failed: list[str] = []
    for url in urls:
        try:
            body = decode_if_base64(fetch(url))
        except SystemExit as error:
            print(f"  ! {url}: {error}")
            failed.append(url)
            continue
        found = body.splitlines()
        usable = sum(1 for line in found if parse_line(line) is not None)
        print(f"  {url}\n      {len(found)} lines, {usable} usable configs")
        lines.extend(found)
    return lines, failed


def fetch(url: str) -> str:
    last_error: Exception | None = None
    for attempt in range(1, FETCH_ATTEMPTS + 1):
        try:
            request = urllib.request.Request(
                url, headers={"User-Agent": f"Free-Configs/1.0 (+https://github.com/{geo.GITHUB_ID})"}
            )
            with urllib.request.urlopen(request, timeout=FETCH_TIMEOUT) as response:
                return response.read().decode("utf-8", "replace")
        except ValueError as error:
            # urllib raises ValueError, not URLError, for a URL with no scheme
            # -- the likeliest typo in a hand-edited sources.txt. Left to
            # escape it would kill the whole build, taking the healthy sources
            # with it, and print a traceback instead of naming the bad line.
            raise SystemExit(f"could not fetch {url}: {error}") from None
        except RETRYABLE_FETCH_ERRORS as error:
            if is_permanent_http_error(error):
                # A wrong or removed URL will answer the same way every time;
                # retrying it just delays the other sources.
                raise SystemExit(f"could not fetch {url}: {error}") from None
            last_error = error
            print(f"  fetch attempt {attempt}/{FETCH_ATTEMPTS} failed: {error}")
            if attempt < FETCH_ATTEMPTS:
                time.sleep(3 * attempt)
    raise SystemExit(f"could not fetch {url}: {last_error}")


def cap_nodes(nodes: list, limit: int) -> list:
    """Trim the pool to ``limit`` nodes.

    This used to interleave two port buckets and rank source nodes above the
    twins rule 9 invented. Rule 9 converts rather than duplicates now, so every
    node is an original on port 443 and there is nothing left to balance or
    rank -- the first ``limit`` will do, and keeping input order makes the
    choice deterministic.
    """
    return nodes if len(nodes) <= limit else nodes[:limit]


def locate_xray() -> str:
    explicit = os.environ.get("XRAY_BIN")
    if explicit:
        if not os.path.exists(explicit):
            raise SystemExit(f"XRAY_BIN points at a missing file: {explicit}")
        return explicit
    found = shutil.which("xray")
    if found:
        return found
    for candidate in (
        os.path.join(REPO_ROOT, "bin", "xray"),
        os.path.join(REPO_ROOT, "bin", "xray.exe"),
    ):
        if os.path.exists(candidate):
            return candidate
    raise SystemExit(
        "Xray-core binary not found. Set XRAY_BIN, or place it at bin/xray. "
        f"patterniha/Xray-core {MIN_XRAY_VERSION} or newer is required: earlier "
        "builds lack masks and dial modes the published variants use."
    )


def existing_links(path: str) -> list[str]:
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as handle:
        return [line.strip() for line in handle if line.strip() and not line.startswith("#")]


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def render(links: list[str], counts: dict, sources: list[str]) -> str:
    """configs.txt: a short, readable header, then every config."""
    header = [
        f"#profile-title: {PROFILE_TITLE}",
        f"#profile-update-interval: {UPDATE_INTERVAL_DAYS}",
        f"#profile-web-page-url: {PROFILE_PAGE}",
        (
            f"# {len(links)} configs from {len(links) // counts['published_variants']} healthy nodes"
            f" x {counts['published_variants']} variants,"
            f" tested from {counts.get('final_total', 0)}"
            if counts.get("published_variants", 1) > 1
            else f"# {len(links)} nodes, from {counts.get('final_total', 0)} tested"
        ),
        f"# generated {_stamp()} from {len(sources)} source(s), listed in sources.txt",
    ]
    if counts.get("country_summary"):
        header.append(f"# countries: {counts['country_summary']}")
    endpoints = counts.get("endpoints", [e.host for e in healthcheck.TEST_ENDPOINTS])
    header.append(
        f"# criterion: a real proxied request succeeded in all"
        f" {counts.get('rounds', healthcheck.ROUNDS)} independent runs"
        f" ({', '.join(endpoints)})"
    )
    # Say plainly what was tested and what was not: fm and dialMode go on after
    # the check, so the criterion above is a claim about the nodes, not about
    # the masking they ship with.
    deferred = [key for key in transform.VARIANT_KEYS if counts.get(f"published_with_{key}")]
    if deferred:
        listed = ", ".join(deferred[:-1]) + " and " + deferred[-1] if len(deferred) > 1 else deferred[0]
        header.append(
            f"# {listed} applied after testing, to nodes that had already passed"
        )
    if counts.get("published_without_tls"):
        header.append(
            f"# {counts['published_without_tls']} configs published without TLS;"
            " every node was tested over TLS only"
        )
    if "flaky_percent" in counts:
        header.append(
            f"# {counts['flaky_percent']}% of nodes that worked at least once"
            " failed at least one run"
        )
    return "\n".join(header) + "\n" + "\n\n".join(links) + "\n"


def render_country(code: str, links: list[str], variants: int) -> str:
    """countries/XX.txt: the same subscription format, one country only."""
    header = [
        f"#profile-title: {geo.profile_title(code)}",
        f"#profile-update-interval: {UPDATE_INTERVAL_DAYS}",
        f"#profile-web-page-url: {PROFILE_PAGE}",
        (
            f"# {len(links)} configs from {len(links) // variants} nodes x {variants} variants"
            if variants > 1
            else f"# {len(links)} nodes"
        )
        + f" exiting from {geo.country_name(code)}",
        f"# generated {_stamp()} -- every country: {geo.RAW_BASE}/{OUTPUT_FILE}",
    ]
    return "\n".join(header) + "\n" + "\n\n".join(links) + "\n"


def signature(links: list[str]) -> set:
    """What a list *is*, ignoring how its configs are numbered.

    A config's name carries its rank inside its country, and ranks follow
    latency, which drifts run to run. Comparing names would rewrite -- and
    commit -- the whole list every day for nothing. This compares each config
    without its name, plus the country that name says it belongs to, so a real
    change (a new node, a dead node, a node that moved country) still counts.
    """
    result = set()
    for link in links:
        node = parse_line(link)
        result.add((geo.link_without_name(link), geo.country_of_tag(node.tag) if node else ""))
    return result


def family(link: str) -> str:
    """IPv6 links carry their address in brackets."""
    return "IPv6" if "@[" in link.split("?", 1)[0] else "IPv4"


def country_entries(links: list[str], codes: list[str], variants: int) -> list[dict]:
    """One entry per country, in published order (biggest first)."""
    return [
        {"code": code, "nodes": len(group) // variants, "configs": len(group)}
        for code, group in geo.group_by_country(links, codes).items()
    ]


def write_text(path: str, text: str) -> None:
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(text)


def write_countries(links: list[str], codes: list[str], variants: int, entries: list[dict]) -> None:
    """countries/XX.txt per known country, plus countries/index.json.

    A country that has no healthy node this run loses its file rather than
    keeping a stale one: a subscription that quietly serves yesterday's dead
    nodes is worse than one that is gone.
    """
    directory = os.path.join(OUTPUT_DIR, COUNTRIES_DIR)
    os.makedirs(directory, exist_ok=True)
    groups = geo.group_by_country(links, codes)
    for kind in FAMILIES:
        folder = os.path.join(directory, kind)
        os.makedirs(folder, exist_ok=True)
        written = set()
        for code, group in groups.items():
            chosen = [link for link in group if family(link) == kind]
            if code == geo.UNKNOWN or not chosen:
                continue
            write_text(os.path.join(folder, f"{code}.txt"), render_country(code, chosen, 1))
            written.add(f"{code}.txt")
        for name in os.listdir(folder):
            if re.fullmatch(r"[A-Z]{2}\.txt", name) and name not in written:
                os.remove(os.path.join(folder, name))
    # The old flat layout.
    for name in os.listdir(directory):
        if re.fullmatch(r"[A-Z]{2}\.txt", name):
            os.remove(os.path.join(directory, name))

    index = {
        "generated": _stamp(),
        "total_configs": len(links),
        "countries": [
            {
                "code": entry["code"],
                "name": geo.country_name(entry["code"]),
                "flag": geo.flag(entry["code"]),
                "nodes": entry["nodes"],
                "configs": entry["configs"],
                "url": None if entry["code"] == geo.UNKNOWN else geo.country_url(entry["code"]),
            }
            for entry in entries
        ],
    }
    write_text(
        os.path.join(directory, COUNTRIES_INDEX),
        json.dumps(index, ensure_ascii=False, indent=2) + "\n",
    )


def update_readmes(entries: list[dict]) -> None:
    """Refresh the country tables in the READMEs, between their markers.

    A README that does not exist, or has no markers, is left alone: this must
    never be the reason a build fails.
    """
    for name, lang in README_FILES:
        path = os.path.join(OUTPUT_DIR, name)
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8") as handle:
            text = handle.read()
        updated = geo.replace_between_markers(text, geo.readme_table(entries, lang))
        if updated is None:
            print(f"  ! {name} has no {geo.README_MARKER_START} markers; table not updated")
        elif updated != text:
            write_text(path, updated)
            print(f"  updated the country table in {name}")


def main() -> int:
    counts: dict = {}

    sources = load_sources()
    print(f"Fetching {len(sources)} source(s)")
    lines, failed = fetch_all(sources)
    counts["sources"] = len(sources)
    counts["sources_failed"] = len(failed)

    if failed and len(failed) == len(sources):
        print(
            f"ERROR: every source failed ({len(failed)}/{len(sources)});"
            f" leaving {OUTPUT_FILE} untouched",
            file=sys.stderr,
        )
        return 1
    if failed:
        print(f"  ! continuing without {len(failed)} unreachable source(s)")

    # Sources overlap heavily, so drop repeats before anything expensive runs.
    # Comparing raw text would miss most of them: the same node routinely
    # appears under a different #comment, or with its query parameters in a
    # different order. Both are cosmetic. Node.identity() compares what the
    # node actually is -- protocol, credentials, address, port and parameters
    # as a sorted set, with the display name excluded -- so reordered fields
    # and renamed copies collapse together. The comment is kept on the copy
    # that survives and is carried through to configs.txt.
    seen: set = set()
    nodes = []
    duplicates = 0
    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        node = parse_line(stripped)
        if node is None:
            continue
        key = node.identity()
        if key in seen:
            duplicates += 1
            continue
        seen.add(key)
        nodes.append(node)
    counts["parsed"] = len(nodes)
    counts["duplicates_dropped"] = duplicates
    print(
        f"  {len(nodes)} distinct configs parsed"
        f" ({duplicates} duplicates dropped, ignoring name and field order)"
    )

    if not nodes:
        # A 200 response can still be the wrong thing -- an error page, or a
        # source that changed format. Say so now rather than after a health
        # check that had nothing to test.
        print(
            f"ERROR: no usable configs parsed from {len(sources)} source(s);"
            f" leaving {OUTPUT_FILE} untouched",
            file=sys.stderr,
        )
        return 1

    print("Applying rules 1-12 (pre-health-check)")
    transformed = transform.transform(nodes, counts)
    for key in (
        "dropped_vmess_cannot_carry_fm",
        "dropped_rule_1_security",
        "dropped_rule_2_transport",
        "dropped_rule_3_no_host",
        "dropped_rule_4_port",
        "dropped_rule_7_8080_with_tls",
        "converted_to_tls_rule_9",
        "dropped_rule_8_443_without_tls",
        "kept_after_rules_1_to_8",
        "dropped_duplicate",
    ):
        if counts.get(key):
            print(f"  {key}: {counts[key]}")
    print(f"  {counts['final_total']} nodes to test")

    if len(transformed) > MAX_NODES_TO_TEST:
        dropped = len(transformed) - MAX_NODES_TO_TEST
        transformed = cap_nodes(transformed, MAX_NODES_TO_TEST)
        counts["dropped_over_cap"] = dropped
        counts["final_total"] = len(transformed)
        print(f"  capped to {MAX_NODES_TO_TEST} nodes for the health check"
              f" ({dropped} dropped)")

    xray = None
    if os.environ.get("SKIP_HEALTHCHECK") == "1":
        print("Skipping rule 14 (SKIP_HEALTHCHECK=1)")
        healthy = transformed
    else:
        rounds = int(os.environ.get("HEALTHCHECK_ROUNDS", healthcheck.ROUNDS))
        counts["rounds"] = rounds
        xray = locate_xray()
        print(f"Health check via {xray} ({rounds} rounds)")
        unsupported = healthcheck.preflight(xray)
        if unsupported:
            print("ERROR: this Xray-core build does not support:", file=sys.stderr)
            for item in unsupported:
                print(f"  - {item}", file=sys.stderr)
            print(
                "Use a build of https://github.com/patterniha/Xray-core based on"
                f" {MIN_XRAY_VERSION} or newer.",
                file=sys.stderr,
            )
            return 1
        healthy = healthcheck.check(xray, transformed, counts, rounds=rounds)
        print(f"  {len(healthy)} healthy")

    if len(healthy) < MIN_HEALTHY_NODES:
        print(
            f"ERROR: only {len(healthy)} healthy nodes"
            f" (minimum {MIN_HEALTHY_NODES}); leaving {OUTPUT_FILE} untouched",
            file=sys.stderr,
        )
        return 1

    # Only now do the survivors become publishable links: fm and dialMode were
    # withheld so the health check measured the nodes rather than the masking,
    # and the output endpoint is a separate setting from the tested one. One
    # survivor becomes one config per FM/DIAL_MODE pair, so this is also where
    # the published list can grow past the number of nodes tested.
    located: dict[int, str] = {}
    if xray is None:
        print("Skipping country detection (it needs the health check's Xray)")
    elif os.environ.get("SKIP_GEO") == "1":
        print("Skipping country detection (SKIP_GEO=1)")
    else:
        print("Detecting the exit country of every healthy node")
        located = healthcheck.locate(xray, healthy, counts)
        print(f"  {len(located)}/{len(healthy)} located")
    measured: list[tuple[str, int]] = [("", 0)] * len(healthy)
    if xray is not None and os.environ.get("SKIP_SPEED") != "1":
        print("Measuring speed and city of every healthy node")
        measured = healthcheck.measure(xray, healthy)
        fast = [i for i, (_, speed) in enumerate(measured) if speed >= healthcheck.MIN_SPEED_KBPS]
        # If nothing measures as fast, the speed target is the likelier fault.
        if fast:
            print(f"  {len(fast)}/{len(healthy)} fast enough")
            located = {new: located[old] for new, old in enumerate(fast) if old in located}
            healthy = [healthy[i] for i in fast]
            measured = [measured[i] for i in fast]
    cities = {id(node): city for node, (city, _) in zip(healthy, measured)}
    speeds = [speed for _, speed in measured]
    history_path = os.path.join(OUTPUT_DIR, STABILITY_FILE)
    history = stability.load(history_path)
    if xray is not None:
        history = stability.update(history, transformed, healthy)
        stability.save(history_path, history)
    # Most reliable first; the sort is stable, so latency breaks ties.
    order = sorted(range(len(healthy)),
                   key=lambda i: (-stability.score(history, healthy[i]), -speeds[i]))
    located = {new: located[old] for new, old in enumerate(order) if old in located}
    healthy = [healthy[i] for i in order]
    arranged = geo.arrange(healthy, located)
    keep = [i for i, rank in enumerate(arranged.ranks) if rank <= MAX_PER_COUNTRY]
    arranged = geo.Arranged(*([column[i] for i in keep] for column in arranged))
    healthy = arranged.nodes
    stable = [stability.is_stable(history, node) for node in arranged.nodes]

    published = transform.finalise(arranged.nodes, counts)
    variants = counts.get("published_variants", 1)
    endpoints = list(dict.fromkeys(
        transform.endpoint_text(v.ip, v.port) + ("" if v.security == "tls" else " without TLS")
        for v in transform.VARIANTS
    ))
    print(
        f"Finalising {len(healthy)} healthy nodes"
        + (f" x {variants} variants = {len(published)} configs" if variants > 1 else "")
        + f", publishing on {', '.join(endpoints)}"
    )

    codes = geo.name_published(published, arranged, [v.prefix_name for v in transform.VARIANTS],
                               [cities.get(id(node), "") for node in arranged.nodes])
    links = [node.to_link() for node in published]
    entries = country_entries(links, codes, variants)
    counts["country_summary"] = " · ".join(
        f"{geo.flag(entry['code'])} {entry['code'] if entry['code'] != geo.UNKNOWN else geo.UNKNOWN_NAME}"
        f" {entry['nodes']}"
        for entry in entries
    )
    print(f"  countries: {counts['country_summary']}")
    output_path = os.path.join(OUTPUT_DIR, OUTPUT_FILE)
    base64_path = os.path.join(OUTPUT_DIR, OUTPUT_FILE_BASE64)
    main_links = [link for link in links if family(link) == "IPv4"]
    stable_links = [
        link for index, link in enumerate(links)
        if stable[index // variants] and family(link) == "IPv4"
    ]
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    write_text(
        os.path.join(OUTPUT_DIR, STABLE_FILE),
        "\n".join([f"#profile-title: {geo.GITHUB_ID} | Stable", "\n\n".join(stable_links)]) + "\n",
    )
    countries_ready = os.path.exists(base64_path) and os.path.exists(
        os.path.join(OUTPUT_DIR, COUNTRIES_DIR, COUNTRIES_INDEX)
    ) and os.path.isdir(os.path.join(OUTPUT_DIR, COUNTRIES_DIR, "IPv4")
    )

    # Compared by what the configs are, not by what they are called: the health
    # check orders by measured latency, which drifts run to run, and the names
    # carry that order. An order-sensitive or name-sensitive comparison would
    # rewrite the files and commit every day even when nothing actually
    # changed. The base64 file and the country files must exist too, or a
    # deleted one would never come back.
    if countries_ready and signature(main_links) == signature(existing_links(output_path)):
        print(f"{OUTPUT_FILE} already up to date ({len(links)} configs); not rewriting")
        update_readmes(entries)
        return 0

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    document = render(main_links, {**counts, "published_variants": 1}, sources)
    with open(output_path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(document)
    with open(base64_path, "w", encoding="ascii", newline="\n") as handle:
        handle.write(base64.b64encode(document.encode("utf-8")).decode("ascii") + "\n")
    write_countries(links, codes, variants, entries)
    update_readmes(entries)

    print(f"Wrote {output_path} ({len(links)} nodes) and {base64_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
