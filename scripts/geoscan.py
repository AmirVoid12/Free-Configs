"""Exit-country detection by asking several GEO APIs and letting them vote.

No single IP-geolocation database is right about every address. Measured
side by side on one IP, six services said "DE" and one said "AE": trusting any
one of them would have put a node in the wrong country file. So every node is
asked through itself ("what is my IP and where is it?") by several independent
services, and a country is accepted only when QUORUM of them agree.

Providers (all HTTPS, no API key, no signup):

    cloudflare   /cdn-cgi/trace    no rate limit, the first choice
    ipinfo       ipinfo.io/json
    ipwho        ipwho.is
    country.is   api.country.is
    geojs        get.geojs.io
    ip.sb        api.ip.sb/geoip

ip-api.com is what the Scanner project uses, but its free tier is HTTP only
and limited to 45 requests a minute, which cannot serve a few hundred nodes.

This module is pure parsing and voting: no sockets, no Xray. The network side
(tunnelling a request through a node) lives in healthcheck.py, so everything
here needs no network.

Add a provider: append a Provider to PROVIDERS with a parser for its reply.
"""

from __future__ import annotations

import json
import re
from typing import Callable, NamedTuple

# How many independent providers must name the same country.
QUORUM = 2
# Cloudflare answers XX for "no idea" and T1 for Tor; neither is a country.
NOT_A_COUNTRY = frozenset({"XX", "T1", "ZZ", ""})

_CODE = re.compile(r"[A-Z]{2}")


class Provider(NamedTuple):
    name: str                                   # one vote per name
    host: str
    path: str
    parse: Callable[[str], tuple[str, str]]     # body -> (ip, country)


def _clean(code: object) -> str:
    value = str(code or "").strip().upper()
    return value if _CODE.fullmatch(value) and value not in NOT_A_COUNTRY else ""


def parse_trace(text: str) -> tuple[str, str]:
    """``(ip, country)`` from a /cdn-cgi/trace body (``ip=`` and ``loc=``)."""
    fields: dict[str, str] = {}
    for line in text.splitlines():
        key, sep, value = line.partition("=")
        if sep:
            fields[key.strip()] = value.strip()
    country = _clean(fields.get("loc"))
    return (fields.get("ip", ""), country) if country else ("", "")


def _json_parser(country_key: str, ip_key: str = "ip", must_be: tuple[str, object] | None = None):
    def parse(text: str) -> tuple[str, str]:
        try:
            data = json.loads(text)
        except ValueError:
            return "", ""
        if not isinstance(data, dict):
            return "", ""
        if must_be is not None and data.get(must_be[0]) != must_be[1]:
            return "", ""
        country = _clean(data.get(country_key))
        return (str(data.get(ip_key) or ""), country) if country else ("", "")

    return parse


PROVIDERS: tuple[Provider, ...] = (
    # The first two are not behind Cloudflare, so they see the exit that
    # ordinary websites see. Cloudflare Workers nodes can leave from a
    # different address towards Cloudflare-hosted services.
    Provider("ipinfo", "ipinfo.io", "/json", _json_parser("country")),
    Provider("seeip", "api.seeip.org", "/geoip", _json_parser("country_code")),
    Provider("cloudflare", "www.cloudflare.com", "/cdn-cgi/trace", parse_trace),
    Provider("ipwho", "ipwho.is", "/", _json_parser("country_code", must_be=("success", True))),
    Provider("country.is", "api.country.is", "/", _json_parser("country")),
    Provider("geojs", "get.geojs.io", "/v1/ip/country.json", _json_parser("country")),
    Provider("ip.sb", "api.ip.sb", "/geoip", _json_parser("country_code")),
    # Same service as "cloudflare" on another hostname: a fallback for when one
    # name is blocked or slow, not a second vote (votes are counted by name).
    Provider("cloudflare", "one.one.one.one", "/cdn-cgi/trace", parse_trace),
)


def tally(answers: dict[str, str]) -> tuple[str, int]:
    """``(country, votes)`` for the best-supported country among
    ``{provider name: country}``; ``("", 0)`` for no answers. A tie is broken
    in favour of Cloudflare's answer, then alphabetically, so the result never
    depends on dict order."""
    votes: dict[str, int] = {}
    for country in answers.values():
        if country:
            votes[country] = votes.get(country, 0) + 1
    if not votes:
        return "", 0
    cloudflare = answers.get("cloudflare", "")
    best = max(votes, key=lambda c: (votes[c], c == cloudflare, -ord(c[0]), -ord(c[1])))
    return best, votes[best]


def decide(answers: dict[str, str], quorum: int = QUORUM) -> str:
    """The agreed country, or "" when it cannot be trusted: fewer than
    ``quorum`` votes, no strict majority, or ipinfo (what ordinary websites
    see) saying something else. Unknown is better than a wrong country."""
    country, votes = tally(answers)
    if votes < quorum or votes * 2 <= sum(1 for value in answers.values() if value):
        return ""
    if answers.get("ipinfo") not in (None, "", country):
        return ""
    return country


def parse_city(text: str, country: str = "") -> str:
    """The city in a provider's JSON reply, or "".

    With ``country`` given, a reply that names a different country is ignored:
    providers disagree about some IPs, and a city from the wrong country would
    put a wrong name next to the flag."""
    try:
        data = json.loads(text)
    except ValueError:
        return ""
    if not isinstance(data, dict):
        return ""
    if country:
        said = _clean(data.get("country_code") or data.get("country"))
        if said and said != country:
            return ""
    city = data.get("city")
    return " ".join(city.split())[:30] if isinstance(city, str) else ""


# Every one of these answers with a JSON object that has a "city" field. They
# are tried in turn until one gives a city: ipinfo.io alone throttles the many
# parallel build machines, which left most nodes named after their country.
CITY_SOURCES: tuple[tuple[str, str], ...] = (
    ("ipinfo.io", "/json"),
    ("api.seeip.org", "/geoip"),
    ("ipwho.is", "/"),
    ("api.ip.sb", "/geoip"),
    ("get.geojs.io", "/v1/ip/geo.json"),
)
