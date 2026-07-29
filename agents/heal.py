#!/usr/bin/env python3
"""Self healing: re-derive field readers when the DOM moves.

This is the node that makes the thing an agent rather than a scraper with extra
steps. Portals reshape their markup on their own schedule and never warn you.
A fixed selector set is a scraper with a half life; a runtime that notices its
own coverage collapse, re-derives the readers from the page it just fetched,
verifies the proposal actually improves extraction and writes it back to the
contract is a machine that survives the churn.

Model is the LOCAL vLLM engine (qwen3-30b on :8000). It does not call the
Claude API: interactive Claude is already in the loop at build time and an API
self call from a graph node is prohibited.

The proposal is never trusted. It is applied to the same page, coverage is
re-measured, and it is accepted only if it beats what it replaced.
"""
from __future__ import annotations

import json
import re

import requests

VLLM = "http://localhost:8000/v1/chat/completions"
MODEL = "qwen3-30b"

SYSTEM = """You repair HTML scrapers. Given one listing card's HTML and the field names
that failed to extract, propose a reader for each failed field.

Readers, JSON only:
 {"mode":"attr","attr":"data-id"}
 {"mode":"css_text","selector":".price"}
 {"mode":"css_attr","selector":"a","attr":"href"}
 {"mode":"regex","pattern":"([\\\\d.]+)\\\\s*EUR"}          regex runs over the card's flat text
 {"mode":"link_regex","pattern":"/(\\\\d+)/d"}              regex runs over the card's first href

Rules:
- Never bind to utility classes that look generated (tailwind, hashed, w-full, @container).
- Prefer data-* attributes, then stable semantic classes, then regex over text.
- Use exactly one capture group in regex patterns.
- Reply with ONE json object mapping field name to reader. No prose, no fences."""


def _card_html(html: str, card_selector: str) -> str:
    from selectolax.parser import HTMLParser
    cards = HTMLParser(html).css(card_selector)
    if not cards:
        return html[:6000]
    return cards[0].html[:6000]


def propose(html: str, contract, failed: list[str], timeout: int = 180) -> dict:
    """Ask the local model for readers. Returns {} on any failure, never raises."""
    if not failed:
        return {}
    prompt = (f"Platform: {contract.source_id}\n"
              f"Card selector: {contract.card_selector}\n"
              f"Failed fields: {', '.join(failed)}\n\n"
              f"Card HTML:\n{_card_html(html, contract.card_selector)}")
    try:
        r = requests.post(VLLM, timeout=timeout, json={
            "model": MODEL,
            "messages": [{"role": "system", "content": SYSTEM},
                         {"role": "user", "content": prompt}],
            "temperature": 0.0,
            "max_tokens": 900,
        })
        if r.status_code != 200:
            return {}
        txt = r.json()["choices"][0]["message"]["content"]
    except Exception:
        return {}

    m = re.search(r"\{.*\}", txt, re.S)
    if not m:
        return {}
    try:
        proposal = json.loads(m.group(0))
    except json.JSONDecodeError:
        return {}

    clean = {}
    for k, v in proposal.items():
        if k in failed and isinstance(v, dict) and v.get("mode") in (
                "attr", "css_text", "css_attr", "regex", "link_regex"):
            clean[k] = v
    return clean


def heal(html: str, contract, failed: list[str]):
    """Return (contract, accepted_fields). Accepts only a measured improvement."""
    from .extract import extract_cards, page_coverage

    proposal = propose(html, contract, failed)
    if not proposal:
        return contract, []

    before = page_coverage(extract_cards(html, contract))
    candidate = contract.bump(fields={**contract.fields, **proposal})
    after = page_coverage(extract_cards(html, candidate))

    if after > before:
        candidate.save()
        return candidate, sorted(proposal)
    return contract, []
