"""Package a build as a GitHub Release: one asset per country, versioned by date.

    python scripts/release.py            # run by the workflow after a push

* The version is the date: ``v2026.12.04``. A second release on the same day
  becomes ``v2026.12.04.2``, then ``.3`` -- it is worked out from the tags that
  already exist, so nobody has to bump anything.
* The assets are ``US.txt``, ``DE.txt``... (one subscription per country, the
  files from countries/), plus ``configs.txt``, ``configs_base64.txt`` and
  ``index.json``. Release assets can be fetched through a link that never
  changes, whatever the version:

      https://github.com/<repo>/releases/latest/download/US.txt

* Old releases are pruned by the workflow, which keeps the newest KEEP.

This script only prepares things (version, staged files, notes) and prints
them for the workflow to hand to ``gh release create``; it never talks to
GitHub itself, so scripts/test_rules.py covers all of it without a network.
"""

from __future__ import annotations

import datetime
import json
import os
import re
import shutil
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import geo  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STAGING = "release"
NOTES_FILE = "release-notes.md"   # beside the staging dir, so it is not an asset
KEEP = 14                      # releases kept; the workflow deletes older ones
EXTRA_ASSETS = ("configs.txt", "configs_base64.txt", "stable.txt")
_TAG = re.compile(r"v\d{4}\.\d{2}\.\d{2}(?:\.\d+)?")


def next_version(tags: list[str], today: datetime.date) -> str:
    """``vYYYY.MM.DD``, or that with ``.N`` appended if today's is taken."""
    base = f"v{today:%Y.%m.%d}"
    taken = {tag.strip() for tag in tags}
    if base not in taken:
        return base
    number = 2
    while f"{base}.{number}" in taken:
        number += 1
    return f"{base}.{number}"


def is_release_tag(tag: str) -> bool:
    return bool(_TAG.fullmatch(tag.strip()))


def asset_url(name: str) -> str:
    """The never-changing link to an asset of the newest release."""
    return f"https://github.com/{geo.REPO}/releases/latest/download/{name}"


def countries_of(index: dict) -> list[dict]:
    """The countries that have a file of their own (Unknown has none)."""
    return [c for c in index.get("countries", []) if c.get("code") != geo.UNKNOWN and c.get("url")]


def render_notes(index: dict, version: str) -> str:
    """Release notes, English first and Persian after, each self-contained."""
    countries = countries_of(index)
    total = index.get("total_configs", 0)

    def table(lang: str) -> str:
        head = {"en": ("Country", "Nodes", "Subscription"), "fa": ("کشور", "نود", "اشتراک")}[lang]
        rows = [f"| {head[0]} | {head[1]} | {head[2]} |", "| --- | ---: | --- |"]
        for entry in countries:
            code = entry["code"]
            rows.append(
                f"| {geo.flag(code)} {geo.country_name(code, lang)} (`{code}`)"
                f" | {entry['nodes']} | `{asset_url(code + '.txt')}` |"
            )
        if not countries:
            rows.append("| - | - | - |")
        return "\n".join(rows)

    return "\n".join([
        f"## {geo.GITHUB_ID} · Free-Configs {version}",
        "",
        f"{total} health-checked configs in {len(countries)} countries, grouped by the country"
        " each node exits from. Pick your country, copy its link into your client.",
        "",
        table("en"),
        "",
        f"All countries: `{asset_url('configs.txt')}`"
        f" (base64: `{asset_url('configs_base64.txt')}`)",
        "",
        "These links always point at the newest release.",
        "",
        "---",
        "",
        f"## {geo.GITHUB_ID} · Free-Configs {version} (فارسی)",
        "",
        f"{total} کانفیگ تست‌شده در {len(countries)} کشور، دسته‌بندی‌شده بر اساس کشور خروجی هر نود."
        " کشور خودت رو انتخاب کن و لینکش رو توی کلاینت اضافه کن.",
        "",
        table("fa"),
        "",
        f"همه‌ی کشورها: `{asset_url('configs.txt')}`"
        f" (base64: `{asset_url('configs_base64.txt')}`)",
        "",
        "این لینک‌ها همیشه به آخرین ریلیز اشاره می‌کنن.",
        "",
    ])


def stage(root: str, staging: str) -> list[str]:
    """Copy what a release carries into ``staging``; returns the asset names.

    Raises FileNotFoundError when there is nothing to release, so a broken
    build can never publish an empty release."""
    countries_dir = os.path.join(root, "countries")
    index_path = os.path.join(countries_dir, "index.json")
    if not os.path.isfile(index_path):
        raise FileNotFoundError(f"{index_path} is missing: nothing to release")
    shutil.rmtree(staging, ignore_errors=True)
    os.makedirs(staging)

    names: list[str] = []
    ipv4_dir = os.path.join(countries_dir, "IPv4")
    for name in sorted(os.listdir(ipv4_dir) if os.path.isdir(ipv4_dir) else []):
        if re.fullmatch(r"[A-Z]{2}\.txt", name):
            shutil.copy2(os.path.join(ipv4_dir, name), os.path.join(staging, name))
            names.append(name)
    ipv6_dir = os.path.join(countries_dir, "IPv6")
    if os.path.isdir(ipv6_dir):
        for name in sorted(os.listdir(ipv6_dir)):
            if re.fullmatch(r"[A-Z]{2}\.txt", name):
                asset = name.replace(".txt", "-IPv6.txt")
                shutil.copy2(os.path.join(ipv6_dir, name), os.path.join(staging, asset))
                names.append(asset)
    for name in EXTRA_ASSETS:
        source = os.path.join(root, name)
        if os.path.isfile(source):
            shutil.copy2(source, os.path.join(staging, name))
            names.append(name)
    shutil.copy2(index_path, os.path.join(staging, "index.json"))
    names.append("index.json")
    if not any(re.fullmatch(r"[A-Z]{2}\.txt", n) for n in names):
        raise FileNotFoundError("no country file to release")
    return names


def git_tags(root: str) -> list[str]:
    result = subprocess.run(
        ["git", "tag", "--list", "v*"], cwd=root, capture_output=True, text=True, check=True
    )
    return [line for line in result.stdout.splitlines() if is_release_tag(line)]


def main() -> int:
    try:
        with open(os.path.join(ROOT, "countries", "index.json"), encoding="utf-8") as handle:
            index = json.load(handle)
        names = stage(ROOT, os.path.join(ROOT, STAGING))
    except (OSError, ValueError) as error:
        print(f"nothing to release: {error}", file=sys.stderr)
        return 1

    version = next_version(git_tags(ROOT), datetime.datetime.now(datetime.timezone.utc).date())
    notes_path = os.path.join(ROOT, NOTES_FILE)
    with open(notes_path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(render_notes(index, version))

    print(f"release {version}: {len(names)} assets in {STAGING}/")
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write(f"version={version}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
