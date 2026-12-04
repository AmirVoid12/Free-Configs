"""Test the published configs from your own Iranian connection. Free: no server.

    python3 scripts/iran_test.py            # VPN OFF; writes iran/<ISP>.txt
    python3 scripts/iran_test.py --push     # ...and commits and pushes it

Run it once on each network (MCI, Irancell, TCI...) to get a list for each.
Needs bin/xray (patterniha/Xray-core). --allow-vpn is for trying the script
outside Iran; it writes iran/test.txt and never pushes.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import build  # noqa: E402
import geo  # noqa: E402
import healthcheck  # noqa: E402
from nodes import parse_line  # noqa: E402

ISP_BY_ASN = {
    "AS197207": "MCI", "AS44244": "Irancell", "AS58224": "TCI",
    "AS57218": "RighTel", "AS31549": "Shatel",
}
KEEP = 20


def connection() -> tuple[str, str]:
    """``(country, ISP file name)`` of this machine's own connection."""
    with urllib.request.urlopen("https://ipinfo.io/json", timeout=20) as response:
        data = json.load(response)
    asn = str(data.get("org", "")).split(" ")[0]
    safe = "".join(c for c in asn if c.isalnum()) or "unknown"
    return data.get("country", ""), ISP_BY_ASN.get(asn, safe)


def main() -> int:
    trial = "--allow-vpn" in sys.argv
    country, isp = connection()
    if country != "IR" and not trial:
        print(f"This connection is in {country}, not Iran. Turn the VPN off and run again.")
        return 1
    if trial:
        isp = "test"
    links = build.decode_if_base64(build.fetch(f"{geo.RAW_BASE}/{build.OUTPUT_FILE}")).splitlines()
    nodes = [node for node in map(parse_line, links) if node is not None]
    xray = build.locate_xray()
    print(f"Testing {len(nodes)} configs on {isp}")
    healthy = healthcheck.check(xray, nodes)
    speeds = [speed for _, speed in healthcheck.measure(xray, healthy)]
    ranked = sorted(zip(speeds, range(len(healthy))), key=lambda pair: (-pair[0], pair[1]))
    best = [(healthy[i], speed) for speed, i in ranked if speed > 0][:KEEP]
    if not best:
        print("Nothing worked; leaving the previous list as it is.")
        return 1
    relative = os.path.join("iran", f"{isp}.txt")
    os.makedirs(os.path.join(build.REPO_ROOT, "iran"), exist_ok=True)
    header = [
        f"#profile-title: {geo.GITHUB_ID} | Iran {isp}",
        f"# tested on {isp} at {time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}",
    ]
    build.write_text(
        os.path.join(build.REPO_ROOT, relative),
        "\n".join(header) + "\n" + "\n\n".join(node.to_link() for node, _ in best) + "\n",
    )
    for node, speed in best[:5]:
        print(f"  {speed:>5} KB/s  {node.tag}")
    print(f"Wrote {relative} ({len(best)} configs)")
    if "--push" in sys.argv and not trial:
        for command in (["add", relative], ["commit", "-m", f"Iran test: {isp}", "--", relative],
                        ["pull", "--rebase", "--autostash"], ["push"]):
            subprocess.run(["git", "-C", build.REPO_ROOT, *command], check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
