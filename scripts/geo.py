"""Country grouping and clean naming for the published configs.

The health check (healthcheck.locate) finds out which country every healthy
node actually *exits* from, by asking the internet "what is my IP and where is
it" through the node itself. This module turns that into what gets published:

* the nodes ordered country by country (biggest country first, then fastest
  node first inside a country),
* one short, readable name per config:

      🇦🇹 Austria │ Vienna (1)

  A node keeps one number across all its variants; (1) is the best node of
  that city,
* one subscription file per country, and a table of them for the README.

Everything here is pure data and string handling -- no network, no Xray -- so it
needs no network.

Change the GitHub ID shown in every config name in one place: GITHUB_ID.
"""

from __future__ import annotations

import re
from typing import NamedTuple

# Shown at the end of every config name and in every profile title.
GITHUB_ID = "AmirVoid12"
REPO = f"{GITHUB_ID}/Free-Configs"
BRANCH = "main"
RAW_BASE = f"https://raw.githubusercontent.com/{REPO}/{BRANCH}"

# Nodes whose exit country could not be determined.
UNKNOWN = "ZZ"
UNKNOWN_FLAG = "🌐"
UNKNOWN_NAME = "Unknown"
UNKNOWN_NAME_FA = "نامشخص"

# ISO 3166-1 alpha-2 -> English name. Codes missing here still work: they are
# shown by their code (see country_name).
COUNTRY_NAMES: dict[str, str] = {
    "AE": "United Arab Emirates", "AL": "Albania", "AM": "Armenia", "AR": "Argentina",
    "AT": "Austria", "AU": "Australia", "AZ": "Azerbaijan", "BA": "Bosnia and Herzegovina",
    "BD": "Bangladesh", "BE": "Belgium", "BG": "Bulgaria", "BH": "Bahrain",
    "BR": "Brazil", "BY": "Belarus", "CA": "Canada", "CH": "Switzerland",
    "CL": "Chile", "CN": "China", "CO": "Colombia", "CR": "Costa Rica",
    "CY": "Cyprus", "CZ": "Czechia", "DE": "Germany", "DK": "Denmark",
    "DO": "Dominican Republic", "DZ": "Algeria", "EC": "Ecuador", "EE": "Estonia",
    "EG": "Egypt", "ES": "Spain", "FI": "Finland", "FR": "France",
    "GB": "United Kingdom", "GE": "Georgia", "GR": "Greece", "HK": "Hong Kong",
    "HR": "Croatia", "HU": "Hungary", "ID": "Indonesia", "IE": "Ireland",
    "IL": "Israel", "IN": "India", "IQ": "Iraq", "IR": "Iran",
    "IS": "Iceland", "IT": "Italy", "JO": "Jordan", "JP": "Japan",
    "KE": "Kenya", "KG": "Kyrgyzstan", "KH": "Cambodia", "KR": "South Korea",
    "KW": "Kuwait", "KZ": "Kazakhstan", "LB": "Lebanon", "LI": "Liechtenstein",
    "LK": "Sri Lanka", "LT": "Lithuania", "LU": "Luxembourg", "LV": "Latvia",
    "MA": "Morocco", "MD": "Moldova", "ME": "Montenegro", "MK": "North Macedonia",
    "MN": "Mongolia", "MT": "Malta", "MX": "Mexico", "MY": "Malaysia",
    "NG": "Nigeria", "NL": "Netherlands", "NO": "Norway", "NP": "Nepal",
    "NZ": "New Zealand", "OM": "Oman", "PA": "Panama", "PE": "Peru",
    "PH": "Philippines", "PK": "Pakistan", "PL": "Poland", "PT": "Portugal",
    "QA": "Qatar", "RO": "Romania", "RS": "Serbia", "RU": "Russia",
    "SA": "Saudi Arabia", "SE": "Sweden", "SG": "Singapore", "SI": "Slovenia",
    "SK": "Slovakia", "TH": "Thailand", "TN": "Tunisia", "TR": "Turkey",
    "TW": "Taiwan", "UA": "Ukraine", "US": "United States", "UY": "Uruguay",
    "UZ": "Uzbekistan", "VN": "Vietnam", "ZA": "South Africa",
}

# Persian names, for README.fa.md. A code without one falls back to English.
COUNTRY_NAMES_FA: dict[str, str] = {
    "AE": "امارات متحده عربی", "AL": "آلبانی", "AM": "ارمنستان", "AR": "آرژانتین",
    "AT": "اتریش", "AU": "استرالیا", "AZ": "آذربایجان", "BA": "بوسنی و هرزگوین",
    "BD": "بنگلادش", "BE": "بلژیک", "BG": "بلغارستان", "BH": "بحرین",
    "BR": "برزیل", "BY": "بلاروس", "CA": "کانادا", "CH": "سوئیس",
    "CL": "شیلی", "CN": "چین", "CO": "کلمبیا", "CR": "کاستاریکا",
    "CY": "قبرس", "CZ": "جمهوری چک", "DE": "آلمان", "DK": "دانمارک",
    "DO": "جمهوری دومینیکن", "DZ": "الجزایر", "EC": "اکوادور", "EE": "استونی",
    "EG": "مصر", "ES": "اسپانیا", "FI": "فنلاند", "FR": "فرانسه",
    "GB": "بریتانیا", "GE": "گرجستان", "GR": "یونان", "HK": "هنگ‌کنگ",
    "HR": "کرواسی", "HU": "مجارستان", "ID": "اندونزی", "IE": "ایرلند",
    "IL": "اسرائیل", "IN": "هند", "IQ": "عراق", "IR": "ایران",
    "IS": "ایسلند", "IT": "ایتالیا", "JO": "اردن", "JP": "ژاپن",
    "KE": "کنیا", "KG": "قرقیزستان", "KH": "کامبوج", "KR": "کره جنوبی",
    "KW": "کویت", "KZ": "قزاقستان", "LB": "لبنان", "LI": "لیختن‌اشتاین",
    "LK": "سریلانکا", "LT": "لیتوانی", "LU": "لوکزامبورگ", "LV": "لتونی",
    "MA": "مراکش", "MD": "مولداوی", "ME": "مونته‌نگرو", "MK": "مقدونیه شمالی",
    "MN": "مغولستان", "MT": "مالت", "MX": "مکزیک", "MY": "مالزی",
    "NG": "نیجریه", "NL": "هلند", "NO": "نروژ", "NP": "نپال",
    "NZ": "نیوزیلند", "OM": "عمان", "PA": "پاناما", "PE": "پرو",
    "PH": "فیلیپین", "PK": "پاکستان", "PL": "لهستان", "PT": "پرتغال",
    "QA": "قطر", "RO": "رومانی", "RS": "صربستان", "RU": "روسیه",
    "SA": "عربستان سعودی", "SE": "سوئد", "SG": "سنگاپور", "SI": "اسلوونی",
    "SK": "اسلواکی", "TH": "تایلند", "TN": "تونس", "TR": "ترکیه",
    "TW": "تایوان", "UA": "اوکراین", "US": "ایالات متحده", "UY": "اروگوئه",
    "UZ": "ازبکستان", "VN": "ویتنام", "ZA": "آفریقای جنوبی",
}


def is_country_code(code: str) -> bool:
    return len(code) == 2 and code.isascii() and code.isalpha() and code.isupper()


def flag(code: str) -> str:
    """The flag emoji for an ISO code: two regional-indicator letters."""
    if not is_country_code(code) or code == UNKNOWN:
        return UNKNOWN_FLAG
    return "".join(chr(0x1F1E6 + ord(letter) - ord("A")) for letter in code)


def country_name(code: str, lang: str = "en") -> str:
    if code == UNKNOWN:
        return UNKNOWN_NAME_FA if lang == "fa" else UNKNOWN_NAME
    if lang == "fa" and code in COUNTRY_NAMES_FA:
        return COUNTRY_NAMES_FA[code]
    return COUNTRY_NAMES.get(code, code)


def normalise_code(value: str | None) -> str:
    """An upstream answer as a country code, or UNKNOWN if it is not one."""
    code = (value or "").strip().upper()
    # Cloudflare answers XX for "no idea" and T1 for Tor; neither is a country.
    if code in ("XX", "T1", UNKNOWN) or not is_country_code(code):
        return UNKNOWN
    return code


class Arranged(NamedTuple):
    nodes: list          # the healthy nodes, country by country
    codes: list[str]     # codes[i] is the country of nodes[i]
    ranks: list[int]     # ranks[i]: 1-based place of nodes[i] inside its country


MAX_PER_SERVER = 3   # nodes of one country that may share one host / address


def _server_keys(node) -> list[tuple[str, str]]:
    """What makes two nodes 'the same server' for the per-country cap: their
    host (a Cloudflare node's address is the shared test endpoint, so only the
    host tells them apart) and, for a node published as-is, its own address."""
    if not hasattr(node, "get"):
        return []   # not a Node (tests arrange plain labels): nothing to compare
    keys = []
    host = (node.get("host") or "").lower()
    if host:
        keys.append(("host", host))
    if not getattr(node, "behind_cf", True) and node.address:
        keys.append(("addr", node.address.lower()))
    if not keys:
        keys.append(("addr", (node.address or "").lower()))
    return keys


def arrange(healthy: list, located: dict[int, str], max_per_server: int = MAX_PER_SERVER) -> Arranged:
    """Order ``healthy`` country by country.

    ``located`` maps an index into ``healthy`` to a country code; a missing
    index is an unknown country. Countries are in alphabetical order, unknown
    last. Inside a country the incoming order is kept, which
    is the health check's fastest-first order -- so rank 1 is the fastest node
    that country has.
    """
    codes = [normalise_code(located.get(index)) for index in range(len(healthy))]
    sizes: dict[str, int] = {}
    for code in codes:
        sizes[code] = sizes.get(code, 0) + 1
    country_order = sorted(sizes, key=lambda c: (c == UNKNOWN, country_name(c), c))
    place = {code: position for position, code in enumerate(country_order)}
    order = sorted(range(len(healthy)), key=lambda i: (place[codes[i]], i))
    # A country must not be twenty copies of one server: keep the best
    # ``max_per_server`` nodes per host/address, drop the rest.
    if max_per_server > 0:
        used: dict[tuple[str, tuple[str, str]], int] = {}
        kept = []
        for i in order:
            keys = [(codes[i], key) for key in _server_keys(healthy[i])]
            if any(used.get(key, 0) >= max_per_server for key in keys):
                continue
            for key in keys:
                used[key] = used.get(key, 0) + 1
            kept.append(i)
        order = kept

    nodes = [healthy[i] for i in order]
    ordered_codes = [codes[i] for i in order]
    seen: dict[str, int] = {}
    ranks: list[int] = []
    for code in ordered_codes:
        seen[code] = seen.get(code, 0) + 1
        ranks.append(seen[code])
    return Arranged(nodes, ordered_codes, ranks)


def variant_labels(prefixes: list[str]) -> list[str]:
    """One distinct label per variant, from its prefix_name.

    A variant without a prefix_name is labelled by its position, and two that
    share one are told apart by theirs, so no two configs of a node can end up
    with the same name. A single unnamed variant needs no label at all.
    """
    if len(prefixes) == 1 and not prefixes[0].strip():
        return [""]
    labels: list[str] = []
    for index, prefix in enumerate(prefixes):
        label = prefix.strip() or f"V{index + 1}"
        if label in labels:
            label = f"{label} #{index + 1}"
        labels.append(label)
    return labels


def clean_name(code: str, number: int, label: str = "", city: str = "",
               score: int | None = None) -> str:
    """``🇦🇹 Austria │ Vienna (1)``. ``label`` tells variants apart and is only
    shown for the IPv6 one (or a later one)."""
    name = f"{flag(code)} {country_name(code)}"
    if city:
        name += f" │ {city}"
    name += f" ({number})"
    if score is not None:
        name += f" ⭐{score}"
    return f"{name} · {label}" if label else name


def group_cities(arranged: Arranged, cities: list[str]) -> list[int]:
    """Indexes of ``arranged.nodes`` with the nodes of one city side by side.
    Countries keep their order; cities follow their best node."""
    first: dict[tuple[str, str], int] = {}
    for i, key in enumerate(zip(arranged.codes, cities)):
        first.setdefault(key, i)
    country: dict[str, int] = {}
    for i, code in enumerate(arranged.codes):
        country.setdefault(code, i)
    return sorted(range(len(cities)), key=lambda i: (
        country[arranged.codes[i]], first[arranged.codes[i], cities[i]], i))


def name_published(published: list, arranged: Arranged, prefixes: list[str],
                   cities: list[str] | None = None, owners: list[int] | None = None,
                   scores: list[int | None] | None = None) -> list[str]:
    """Give every published config its clean name; returns the codes used.

    ``published`` is what transform.finalise made from ``arranged.nodes``: each
    node followed by its variants, so config ``i`` belongs to node
    ``i // variants`` and is variant ``i % variants``.
    """
    variants = len(prefixes)
    if owners is None:
        if len(published) != len(arranged.nodes) * variants:
            raise ValueError(
                f"{len(published)} published configs do not match"
                f" {len(arranged.nodes)} nodes x {variants} variants"
            )
        owners = [i // variants for i in range(len(published))]
    elif len(owners) != len(published):
        raise ValueError("owners do not match published")
    labels = variant_labels(prefixes)
    numbers: dict[tuple[str, str], int] = {}
    node_number: dict[int, int] = {}
    first_config: dict[int, int] = {}
    codes: list[str] = []
    for index, config in enumerate(published):
        node_index = owners[index]
        variant = index - first_config.setdefault(node_index, index)
        code = arranged.codes[node_index]
        city = cities[node_index] if cities else ""
        if node_index not in node_number:
            numbers[code, city] = numbers.get((code, city), 0) + 1
            node_number[node_index] = numbers[code, city]
        # The first variant carries no label; the others need one to differ.
        label = "" if variant == 0 else labels[variant].split()[0]
        config.tag = clean_name(code, node_number[node_index], label, city,
                                scores[node_index] if scores else None)
        codes.append(code)
    return codes


_TAG = re.compile(r"^(\S+) .+ \(\d+\)(?: ⭐\d+)?(?: · .+)?$")


def country_of_tag(tag: str) -> str:
    """The country code a name made by :func:`clean_name` carries, or ""
    for a name that was not."""
    match = _TAG.match(tag)
    if not match:
        return ""
    mark = match.group(1)
    if mark == UNKNOWN_FLAG:
        return UNKNOWN
    if len(mark) == 2 and all(0x1F1E6 <= ord(c) <= 0x1F1FF for c in mark):
        return "".join(chr(ord(c) - 0x1F1E6 + ord("A")) for c in mark)
    return ""


def link_without_name(link: str) -> str:
    """A share link minus its #name: what a config *is*, apart from what it is
    called. Used to tell a real change from a renumbering."""
    return link.split("#", 1)[0]


def group_by_country(links: list[str], codes: list[str]) -> dict[str, list[str]]:
    """Links per country code, keeping the published order."""
    groups: dict[str, list[str]] = {}
    for link, code in zip(links, codes):
        groups.setdefault(code, []).append(link)
    return groups


def profile_title(code: str | None = None) -> str:
    if code is None:
        return f"{GITHUB_ID} | Free-Configs"
    return f"{flag(code)} {GITHUB_ID} | {country_name(code)}"


def country_url(code: str, family: str = "IPv4") -> str:
    return f"{RAW_BASE}/countries/{family}/{code}.txt"


README_MARKER_START = "<!-- COUNTRIES:START -->"
README_MARKER_END = "<!-- COUNTRIES:END -->"

_TABLE_HEADERS = {
    "en": ("Country", "Nodes", "Configs", "Subscription link"),
    "fa": ("کشور", "نود", "کانفیگ", "لینک اشتراک"),
}


def _links_cell(entry: dict) -> str:
    """The IPv4 file, plus the IPv6 file when this country has one."""
    code = entry["code"]
    cell = f"`{country_url(code)}`"
    if "IPv6" in entry.get("families", ()):
        cell += f"<br>IPv6: `{country_url(code, 'IPv6')}`"
    return cell


def readme_table(entries: list[dict], lang: str) -> str:
    """The country table for a README. ``entries`` come from build.py: dicts
    with code, nodes and configs, already in published order. Unknown-country
    nodes have no file of their own and are left out."""
    head = _TABLE_HEADERS[lang]
    lines = [
        "| " + " | ".join(head) + " |",
        "| --- | ---: | ---: | --- |",
    ]
    for entry in entries:
        code = entry["code"]
        if code == UNKNOWN:
            continue
        lines.append(
            f"| {flag(code)} {country_name(code, lang)} (`{code}`)"
            f" | {entry['nodes']} | {entry['configs']} | {_links_cell(entry)} |"
        )
    if len(lines) == 2:
        lines.append("| - | - | - | - |")
    return "\n".join(lines)


def replace_between_markers(text: str, replacement: str) -> str | None:
    """``text`` with what lies between the README markers replaced, or None if
    the markers are missing or out of order."""
    start = text.find(README_MARKER_START)
    end = text.find(README_MARKER_END)
    if start == -1 or end == -1 or end < start:
        return None
    return (
        text[: start + len(README_MARKER_START)]
        + "\n"
        + replacement
        + "\n"
        + text[end:]
    )