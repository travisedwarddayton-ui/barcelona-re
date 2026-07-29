#!/usr/bin/env python3
"""Map raw card fields into the canonical observation schema.

The block key built here is the dedup decision, so it is worth stating why it
looks the way it does. Measured on 2026-07-28 against the 294,257 row energy
certificate register:

    street only              49.9% of buckets resolve to one unit, worst 1,226
    street + m2 (5m2 bucket) 66.0%, worst 173
    street + m2 + floor      86.4%, p90 of 2 candidates, worst 17

So street alone is not a key, and street + area + floor is. The residual 13.6%
is what image hashing resolves, which is why the images are carried.

Street normalisation must be identical on both sides of the join. The register
stores "Carrer Pallars", a portal writes "Carrer del rosselló", so both are
reduced to a bare unaccented name with the way type and articles removed.
"""
from __future__ import annotations

import hashlib
import re
import unicodedata

WAY_TYPES = (
    "carrer", "calle", "carrera", "avinguda", "avenida", "avda", "av",
    "passeig", "paseo", "pg", "rambla", "ronda", "via", "travessera",
    "travesera", "placa", "plaza", "pl", "carretera", "ctra", "cami", "camino",
    "baixada", "pasaje", "passatge", "gran via", "c",
)
ARTICLES = ("de la", "de les", "dels", "del", "de l", "de", "d", "la", "les",
            "el", "els", "les")

_num_re = re.compile(r"[\d][\d.\s]*(?:,\d+)?")


def strip_accents(s: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", s)
                   if not unicodedata.combining(c))


def to_number(raw) -> float | None:
    """Spanish formatting: 529.000 is five hundred thousand, 5,5 is five point five."""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return float(raw)
    m = _num_re.search(str(raw))
    if not m:
        return None
    s = m.group(0).strip().replace(" ", "")
    if "," in s:
        s = s.replace(".", "").replace(",", ".")
    else:
        # dots are thousands separators unless they look like a decimal tail
        if re.fullmatch(r"\d{1,3}(\.\d{3})+", s):
            s = s.replace(".", "")
        elif s.count(".") == 1 and len(s.split(".")[1]) == 3:
            s = s.replace(".", "")
    try:
        return float(s)
    except ValueError:
        return None


def to_coord(raw, limit: float) -> float | None:
    """Coordinates, which must NOT go through to_number().

    to_number resolves a bare dot toward a thousands separator, because for a
    price that is right: 529.000 is five hundred and twenty nine thousand. For a
    coordinate it is a disaster. '41.461' becomes 41461.0 and the property lands
    off the map. Any latitude with exactly three decimal places hits this, which
    is roughly one pisos card in a hundred and is silent.

    A coordinate never carries a thousands separator, since latitude is bounded
    at 90 and longitude at 180. So here both '.' and ',' are decimal points, and
    anything outside the bound is rejected rather than stored as a fact.
    """
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        v = float(raw)
    else:
        m = re.search(r"-?\d+(?:[.,]\d+)?", str(raw))
        if not m:
            return None
        try:
            v = float(m.group(0).replace(",", "."))
        except ValueError:
            return None
    return v if -limit <= v <= limit else None


def to_int(raw) -> int | None:
    v = to_number(raw)
    return int(v) if v is not None else None


def norm_street(raw: str | None) -> str:
    """Bare street name: no way type, no articles, no accents, lowercase."""
    if not raw:
        return ""
    s = strip_accents(str(raw)).lower()
    s = s.split(",")[0]
    s = re.sub(r"[^a-z0-9\s'.]", " ", s)
    s = re.sub(r"\s+", " ", s).strip(" .'")
    for w in sorted(WAY_TYPES, key=len, reverse=True):
        if s.startswith(w + " ") or s == w:
            s = s[len(w):].strip()
            break
    for a in sorted(ARTICLES, key=len, reverse=True):
        if s.startswith(a + " "):
            s = s[len(a):].strip()
            break
    return re.sub(r"\s+", " ", s).strip()


STREET_IN_TEXT = re.compile(
    r"\b((?:" + "|".join(WAY_TYPES) + r")\s+[a-zà-ÿ'’\.\-]+(?:\s+[a-zà-ÿ'’\.\-]+){0,3})"
    r"(?:\s*,\s*(\d+[a-zA-Z]?))?", re.I)


def parse_street(*texts: str) -> tuple[str, str]:
    """Return (street_raw, street_number). Number only when the source prints it."""
    for t in texts:
        if not t:
            continue
        m = STREET_IN_TEXT.search(t)
        if m:
            return m.group(1).strip(" .,"), (m.group(2) or "")
    return "", ""


def m2_bucket(m2: float | None, width: int = 5) -> str:
    return str(int(m2 // width * width)) if m2 else ""


def norm_floor(raw: str | None) -> str:
    if not raw:
        return ""
    s = strip_accents(str(raw)).lower().strip()
    if any(k in s for k in ("bajo", "baix", "planta baja", "pb")):
        return "0"
    if any(k in s for k in ("atico", "atic")):
        return "atic"
    if any(k in s for k in ("entresuelo", "entresol")):
        return "en"
    if any(k in s for k in ("principal", "ppal")):
        return "pr"
    m = re.search(r"\d+", s)
    return m.group(0) if m else ""


def block_key(street_norm: str, m2: float | None, floor: str) -> str:
    """street|m2_bucket|floor. Empty components are kept so the key stays aligned."""
    return f"{street_norm}|{m2_bucket(m2)}|{floor}"


def observation_id(source_id: str, listing_id: str, observed_at: str) -> str:
    return hashlib.sha256(
        f"{source_id}|{listing_id}|{observed_at}".encode()).hexdigest()[:32]


BARRI_SPLIT = re.compile(r"\s*[-–—]\s*|\s*,\s*")


def parse_location(raw: str | None) -> tuple[str, str]:
    """('Barcelona - Dreta de l Eixample') and ('La Marina del Port, Barcelona')
    both carry the barri; the city token is dropped whichever side it sits on."""
    if not raw:
        return "", ""
    parts = [p.strip() for p in BARRI_SPLIT.split(raw) if p.strip()]
    parts = [p for p in parts if strip_accents(p).lower() != "barcelona"]
    if not parts:
        return "", ""
    return parts[-1], (parts[0] if len(parts) > 1 else "")


def _flag(v):
    """Tri-state: True, False, or None when the source simply did not say."""
    if v is None or v == "":
        return None
    s = str(v).strip().lower()
    if s in ("true", "1", "yes", "si", "sí"):
        return True
    if s in ("false", "0", "no", "none", "null"):
        return False
    try:
        return float(s) > 0          # e.g. fotocasa's reducedPrice is an amount
    except ValueError:
        return True


def normalise(rec: dict, source_id: str, observed_at: str, run_id: str,
              contract_version: int, healed: bool = False,
              source_domain: str = "", city: str = "Barcelona") -> dict:
    """Raw card dict -> a row matching schema.OBSERVATION."""
    text = rec.get("card_text", "")
    title = rec.get("title") or ""

    price = to_number(rec.get("price"))
    built = to_number(rec.get("built_m2"))
    ppm2 = to_number(rec.get("price_per_m2"))
    if ppm2 is None and price and built:
        ppm2 = round(price / built, 2)

    street_raw, street_no = parse_street(rec.get("address_raw"), title, text)
    barri, district = parse_location(rec.get("barri_raw") or rec.get("address_raw"))
    if rec.get("district_raw"):
        district = str(rec["district_raw"]).strip()   # observed, not inferred
    floor = norm_floor(rec.get("floor"))
    street_n = norm_street(street_raw)

    ts = to_number(rec.get("listed_ts"))
    if ts and not rec.get("listed_at"):
        import datetime as _dt
        rec["listed_at"] = _dt.datetime.fromtimestamp(
            ts / 1000 if ts > 1e11 else ts).date().isoformat()

    listing_id = str(rec.get("source_listing_id") or rec.get("url") or "")
    ttype = rec.get("transaction_type") or "sale"
    price_unit = "per_month" if ttype in ("rent_long", "rent_seasonal", "room") else "total"

    return {
        "observation_id": observation_id(source_id, listing_id, observed_at),
        "source_id": source_id,
        "city": city,
        "source_domain": source_domain,
        "source_listing_id": listing_id,
        "url": rec.get("url") or "",
        "observed_at": observed_at,
        "crawl_run_id": run_id,
        "crawl_partition": rec.get("_partition", ""),
        "transaction_type": ttype,
        "property_type": rec.get("property_type") or "other",
        "price": price,
        "price_unit": price_unit,
        "currency": "EUR",
        "price_per_m2": ppm2,
        "built_m2": built,
        "rooms": to_int(rec.get("rooms")),
        "baths": to_int(rec.get("baths")),
        "floor": floor,
        "has_lift": None,
        "condition": rec.get("condition") or "",
        "year_built": to_int(rec.get("year_built")),
        "energy_rating": (rec.get("energy_rating") or "").upper()[:2],
        "address_raw": rec.get("address_raw") or "",
        "street": street_n,
        "street_number": street_no,
        "postcode": rec.get("postcode") or "",
        "district_raw": district,
        "barri_raw": barri,
        "lat": to_coord(rec.get("lat"), 90.0),
        "lon": to_coord(rec.get("lon"), 180.0),
        "geo_precision": ("street_number" if street_no else
                          "street" if street_n else
                          "district" if barri else "none"),
        "agent_name": rec.get("agent_name") or "",
        "agent_type": rec.get("agent_type") or "unknown",
        "title": title[:500],
        "description": (rec.get("description") or "")[:4000],
        "card_text": text,
        "raw_attrs": rec.get("raw_attrs") or "{}",
        "image_urls": rec.get("image_urls") or [],
        "image_hashes": [],
        "image_sha256": [],
        "images": [],
        "image_count": 0,
        "listed_at": rec.get("listed_at") or "",
        "listed_since_days": to_int(rec.get("listed_since_days")),
        "price_reduced": _flag(rec.get("price_reduced")),
        "raw_price": to_number(rec.get("raw_price")) or price,
        "is_rented_with_tenants": _flag(rec.get("is_rented_with_tenants")),
        "is_new_construction": _flag(rec.get("is_new_construction")),
        "is_auctioned": _flag(rec.get("is_auctioned")),
        "block_key": block_key(street_n, built, floor),
        "contract_version": contract_version,
        "extract_coverage": 0.0,
        "healed": healed,
    }
