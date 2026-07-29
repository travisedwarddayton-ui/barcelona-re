#!/usr/bin/env python3
"""Contract driven extraction. Pure function of (html, contract).

No model in the hot path. The heal node is the only thing that reaches for an
LLM, and only after coverage falls below the contract threshold.
"""
from __future__ import annotations

import json
import re
import urllib.parse

from selectolax.parser import HTMLParser

from .schema import EXPECTED


def _card_text(card) -> str:
    return re.sub(r"\s+", " ", card.text(separator=" ", strip=True)).strip()


def _first_href(card, base_url: str) -> str:
    for a in card.css("a"):
        href = a.attributes.get("href")
        if href and not href.startswith(("#", "javascript:")):
            return urllib.parse.urljoin(base_url, href)
    return ""


def read_field(spec: dict, card, text: str, href: str) -> str | None:
    """Apply one reader spec. Returns a raw string or None; typing is normalise's job."""
    mode = spec.get("mode")
    val = None

    if mode == "attr":
        val = card.attributes.get(spec["attr"])
    elif mode == "css_text":
        n = card.css_first(spec["selector"])
        val = n.text(strip=True) if n else None
    elif mode == "css_attr":
        n = card.css_first(spec["selector"])
        val = n.attributes.get(spec["attr"]) if n else None
    elif mode == "regex":
        m = re.search(spec["pattern"], text, re.I | re.S)
        val = (m.group(spec.get("group", 1)) if m else None)
    elif mode == "css_regex":
        # regex over ONE element's text rather than the flattened card. Flattening
        # loses node boundaries, which is how the pisos barri reader ended up
        # capturing the tail of the street address glued to the barri name.
        n = card.css_first(spec["selector"])
        val = None
        if n:
            m = re.search(spec["pattern"], n.text(separator=" ", strip=True), re.I | re.S)
            val = (m.group(spec.get("group", 1)) if m else None)
    elif mode == "link_regex":
        m = re.search(spec["pattern"], href, re.I)
        val = (m.group(spec.get("group", 1)) if m else None)
    elif mode == "const":
        val = spec["value"]
    else:
        raise ValueError(f"unknown reader mode {mode!r}")

    if val is None:
        return None
    val = str(val).strip()
    if not val:
        return None
    if "map" in spec:
        # unmapped values are kept verbatim rather than silently nulled, so a
        # new enum value on the platform shows up in the data instead of vanishing
        val = spec["map"].get(val, spec["map"].get(val.upper(), val))
    return val


def _walk(obj, path: str):
    """Dotted path walk. Returns None rather than raising on a missing branch."""
    cur = obj
    for part in path.split("."):
        if isinstance(cur, list):
            if not part.isdigit():
                return None
            idx = int(part)
            cur = cur[idx] if idx < len(cur) else None
        elif isinstance(cur, dict):
            cur = cur.get(part)
        else:
            return None
        if cur is None:
            return None
    return cur


def read_json_field(spec: dict, rec: dict):
    """Readers for JSON-backed sources.

      json       dotted path
      json_kv    look up a {key, value} list, e.g. fotocasa's `features`
      json_list  collect a field from a list, optionally filtered
    """
    mode = spec.get("mode")
    if mode == "json":
        val = _walk(rec, spec["path"])
    elif mode == "json_kv":
        items = _walk(rec, spec["path"]) or []
        val = next((i.get(spec.get("value_field", "value"))
                    for i in items
                    if isinstance(i, dict) and i.get(spec.get("key_field", "key")) == spec["key"]),
                   None)
    elif mode == "json_list":
        items = _walk(rec, spec["path"]) or []
        out = []
        for i in items:
            if not isinstance(i, dict):
                continue
            if "where" in spec and i.get(spec["where"][0]) != spec["where"][1]:
                continue
            v = i.get(spec["field"])
            if v:
                out.append(v)
        return out[: spec.get("limit", 12)]
    elif mode == "const":
        val = spec["value"]
    else:
        return None

    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return str(val)
    val = str(val).strip()
    if "map" in spec:
        val = spec["map"].get(val, val)
    return val or None


def extract_json_records(html: str, contract) -> list[dict]:
    """Sources that hydrate from an embedded JSON payload.

    fotocasa server renders exactly ONE card into the DOM and delivers the other
    thirty inside <script type="application/json" id="__initial_props__">. Read
    the JSON and it becomes the most reliable of the three sources instead of
    the worst: numeric prices, zip code, lat/lon, days on market, price cuts and
    an isRentedWithTenants flag that the markup never exposes.
    """
    m = re.search(
        rf'<script[^>]*id="{re.escape(contract.card_selector)}"[^>]*>(.*?)</script>',
        html, re.S)
    if not m:
        return []
    try:
        payload = json.loads(m.group(1))
    except json.JSONDecodeError:
        return []
    records = _walk(payload, contract.records_path) or []

    out = []
    for r in records:
        if not isinstance(r, dict):
            continue
        rec: dict = {}
        for name, spec in contract.fields.items():
            v = read_json_field(spec, r)
            if v is not None and v != []:
                rec[name] = v
        img = contract.image or {}
        if img.get("mode") == "json_list":
            rec["image_urls"] = read_json_field(img, r) or []
        else:
            rec["image_urls"] = []
        if rec.get("url") and not str(rec["url"]).startswith("http"):
            rec["url"] = urllib.parse.urljoin(contract.base_url, str(rec["url"]))
        rec["card_text"] = ""
        rec["raw_attrs"] = json.dumps(
            {k: r.get(k) for k in (contract.keep_raw or [])}, ensure_ascii=False)[:4000]
        out.append(rec)
    return out


# Markers that a response is a refusal or interstitial rather than an empty
# result set. Measured 2026-07-28: fotocasa serves a 13KB "SENTIMOS LA
# INTERRUPCION" page under load, which parses to zero cards and is therefore
# indistinguishable from "this barri has no listings" unless checked explicitly.
BLOCK_MARKERS = ("sentimos la interrup", "captcha-delivery", "datadome",
                 "please enable js", "access denied", "unusual traffic")


def looks_blocked(html: str, contract) -> bool:
    """True when a zero-card page is a refusal, not an empty result set."""
    low = html[:20000].lower()
    if any(m in low for m in BLOCK_MARKERS):
        return True
    if contract.strategy == "json_script":
        # the payload is always present on a real listing page, empty or not
        return f'id="{contract.card_selector}"' not in html
    return len(html) < 15000


_LD_RE = re.compile(
    r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', re.S)


def _url_path(u: str) -> str:
    """Join key for LD blocks and cards.

    The card's href has been absolutised against base_url; the LD block usually
    carries the relative form. Comparing paths lets the two meet without caring
    which form each side used. Trailing slash is dropped for the same reason.
    """
    if not u:
        return ""
    return urllib.parse.urlsplit(u).path.rstrip("/")


def ld_json_index(html: str, join_key: str) -> dict:
    """Map url-path -> parsed JSON-LD object for every block that declares one.

    A malformed block is skipped rather than failing the page: these are written
    by the portal's templating and one bad escape must not cost thirty cards.
    """
    out = {}
    for raw in _LD_RE.findall(html):
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            continue
        for node in (obj if isinstance(obj, list) else [obj]):
            if not isinstance(node, dict):
                continue
            key = _url_path(str(_walk(node, join_key) or ""))
            if key:
                out.setdefault(key, node)
    return out


def extract_cards(html: str, contract) -> list[dict]:
    """Return one raw dict per listing. Missing fields are absent, never invented."""
    if contract.strategy == "json_script":
        return extract_json_records(html, contract)
    tree = HTMLParser(html)
    ld_spec = getattr(contract, "ld_json", None) or {}
    ld_by_url = ld_json_index(html, ld_spec.get("join", "url")) if ld_spec else {}
    cards = tree.css(contract.card_selector)
    out = []
    for card in cards:
        text = _card_text(card)
        href = _first_href(card, contract.base_url)
        rec: dict = {}
        for name, spec in contract.fields.items():
            v = read_field(spec, card, text, href)
            if v is not None:
                rec[name] = v
        rec.setdefault("url", href)

        # JSON-LD fills only what the DOM did not yield. The card stays the source
        # of truth, so a contract that later learns to read a field from the markup
        # silently takes precedence and nothing has to be un-wired here.
        if ld_by_url:
            node = ld_by_url.get(_url_path(rec.get("url", "")))
            if node:
                for name, path in (ld_spec.get("fields") or {}).items():
                    if rec.get(name) in (None, ""):
                        v = _walk(node, path)
                        if v not in (None, "", []):
                            rec[name] = str(v)

        rec["card_text"] = text[:4000]
        rec["raw_attrs"] = json.dumps(
            {k: v for k, v in card.attributes.items()
             if k.startswith("data-") or k == "id"}, ensure_ascii=False)[:4000]

        img = contract.image or {}
        urls = []
        if img.get("selector"):
            for n in card.css(img["selector"])[: img.get("max_images", 8)]:
                u = n.attributes.get(img.get("attr", "src")) or n.attributes.get("data-src")
                if not u:
                    continue
                if u.startswith("//"):
                    u = "https:" + u
                if u.startswith("http") and not any(
                        s in u for s in img.get("exclude_substrings", [])):
                    urls.append(u)
        rec["image_urls"] = urls
        out.append(rec)
    return out


def coverage(rec: dict) -> float:
    """Fraction of the expected fields this card actually yielded."""
    return sum(1 for f in EXPECTED if rec.get(f) not in (None, "", [])) / len(EXPECTED)


def page_coverage(recs: list[dict]) -> float:
    return sum(coverage(r) for r in recs) / len(recs) if recs else 0.0
