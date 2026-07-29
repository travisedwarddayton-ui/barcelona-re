#!/usr/bin/env python3
"""The scraper agent, as a LangGraph.

    plan -> fetch -> detect_shape -> extract -> [heal] -> normalise
                                                            |
                                       next page <---- emit +
                                                            |
                                                          done

One instance per source, driven entirely by that source's contract. Every node
does one thing, is independently testable and independently retryable. Emit is
idempotent on observation_id, so a re-run converges instead of doubling.
"""
from __future__ import annotations

import datetime as dt
import pathlib
import time
import uuid
from typing import Annotated, TypedDict

import lancedb
import pyarrow as pa
from langgraph.graph import END, START, StateGraph

from . import heal as heal_mod
from . import images as images_mod
import urllib.parse

from .contract import Contract
from .extract import coverage, extract_cards, looks_blocked, page_coverage
from .fetch import Fetcher, SourceBlocked
from .normalise import normalise
from .schema import EXPECTED, OBSERVATION

LAKE = pathlib.Path("/mnt/projects/Deathstar-Lakehouse/lance/Bartholdi")
TABLE = "listing_observation"


def _extend(a: list, b: list) -> list:
    return (a or []) + (b or [])


class State(TypedDict, total=False):
    source_id: str
    transaction_type: str
    max_pages: int
    with_images: bool
    max_images: int
    run_id: str

    page: int
    block_retries: int
    retry_page: bool
    partition_idx: int
    partition_base: str
    url: str
    html: str
    raw_cards: list
    rows: list
    coverage: float
    healed_fields: list
    blocked: bool
    done: bool

    emitted: int
    seen_ids: list
    log: Annotated[list, _extend]


class Agent:
    """A per platform scraping agent. Owns one contract and one rate budget."""

    def __init__(self, source_id: str):
        self.contract = Contract.load(source_id)
        self.source_domain = urllib.parse.urlparse(
            self.contract.base_url).netloc.removeprefix("www.")
        self.fetcher = Fetcher(source_id, min_delay=self.contract.min_delay,
                               proxy=self.contract.proxy)
        self.db = lancedb.connect(LAKE)
        self.graph = self._build()

    # ---------------- nodes ----------------

    def plan(self, s: State) -> State:
        c = self.contract
        tt = s["transaction_type"]
        if tt not in c.list_urls:
            return {"done": True,
                    "log": [f"contract has no list url for transaction '{tt}'"]}
        base = c.list_urls[tt]
        page = s.get("page", 1)
        pi = s.get("partition_idx", 0)
        parts = c.partitions or []
        label = ""
        if parts:
            if pi >= len(parts):
                return {"done": True, "log": ["all partitions exhausted"]}
            base = base.format(partition=parts[pi])
            label = f"[{parts[pi]}] "
        url = base if page == 1 else c.page_template.format(
            url=base, page=page, url_stem=base.rsplit(".", 1)[0])
        return {"url": url, "page": page, "partition_base": base,
                "log": [f"{label}page {page}: {url}"]}

    def fetch(self, s: State) -> State:
        try:
            return {"html": self.fetcher.get(s["url"],
                                             force=bool(s.get("retry_page")))}
        except SourceBlocked as e:
            return {"blocked": True, "done": True, "log": [f"BLOCKED: {e}"]}
        except RuntimeError as e:
            return {"done": True, "log": [f"fetch failed: {e}"]}

    def detect_shape(self, s: State) -> State:
        """Card count is the cheapest shape signal, but zero cards is ambiguous.

        It means EITHER the partition is exhausted OR the platform just refused
        us. Conflating the two silently discarded ~90 percent of every barri:
        el-raval serves 9 pages and 272 listings, and we kept 31, because one
        interstitial mid-walk read as "no more results".
        """
        cards = extract_cards(s["html"], self.contract)
        cov = page_coverage(cards)
        if not cards and looks_blocked(s["html"], self.contract):
            tries = s.get("block_retries", 0)
            if tries < 3:
                time.sleep(20 * (tries + 1))          # back off, then retry the SAME page
                return {"raw_cards": [], "coverage": 0.0,
                        "block_retries": tries + 1, "retry_page": True,
                        "log": [f"  refused (not empty), backing off, retry {tries+1}/3"]}
            return {"raw_cards": [], "coverage": 0.0, "block_retries": 0,
                    "log": ["  still refused after 3 backoffs, advancing partition"]}
        return {"raw_cards": cards, "coverage": cov, "block_retries": 0,
                "retry_page": False,
                "log": [f"  {len(cards)} cards, coverage {cov:.0%}"]}

    def heal(self, s: State) -> State:
        cards = s.get("raw_cards") or []
        if not cards:
            return {"log": ["  heal: no cards to learn from, giving up on this page"]}
        failed = [f for f in EXPECTED
                  if sum(1 for c in cards if c.get(f) not in (None, "", [])) == 0]
        contract, accepted = heal_mod.heal(s["html"], self.contract, failed)
        if not accepted:
            return {"log": [f"  heal: no accepted repair for {failed}"]}
        self.contract = contract
        cards = extract_cards(s["html"], contract)
        cov = page_coverage(cards)
        return {"raw_cards": cards, "coverage": cov, "healed_fields": accepted,
                "log": [f"  healed {accepted} -> contract v{contract.version}, "
                        f"coverage {cov:.0%}"]}

    def normalise(self, s: State) -> State:
        now = dt.datetime.now().astimezone().isoformat(timespec="seconds")
        rows, seen = [], list(s.get("seen_ids") or [])
        parts = self.contract.partitions or []
        part = parts[s.get("partition_idx", 0)] if parts else ""
        for rec in s.get("raw_cards") or []:
            rec["_partition"] = part
            if not rec.get("source_listing_id") and not rec.get("url"):
                continue
            row = normalise(rec, self.contract.source_id, now, s["run_id"],
                            self.contract.version, bool(s.get("healed_fields")),
                            self.source_domain)
            row["transaction_type"] = rec.get("transaction_type") or s["transaction_type"]
            row["extract_coverage"] = coverage(rec)
            if row["source_listing_id"] in seen:
                continue
            seen.append(row["source_listing_id"])
            if s.get("with_images"):
                images_mod.attach(row, self.fetcher, s.get("max_images", 6))
            rows.append(row)
        n_img = sum(r["image_count"] for r in rows)
        return {"rows": rows, "seen_ids": seen,
                "log": [f"  {len(rows)} new rows"
                        + (f", {n_img} images" if s.get("with_images") else "")]}

    def emit(self, s: State) -> State:
        parts = self.contract.partitions or []
        rows = s.get("rows") or []
        if not rows:
            # a partition running dry is normal, not the end of the crawl
            if parts:
                nxt = s.get("partition_idx", 0) + 1
                return {"partition_idx": nxt, "page": 1, "seen_ids": [],
                        "done": nxt >= len(parts),
                        "log": [f"  partition exhausted, advancing to {nxt}/{len(parts)}"]}
            return {"done": True, "log": ["  nothing to emit, stopping"]}
        data = pa.Table.from_pylist(rows, schema=OBSERVATION)
        names = self.db.list_tables()
        names = getattr(names, "tables", names)
        if TABLE not in names:
            tbl = self.db.create_table(TABLE, data=data)
        else:
            tbl = self.db.open_table(TABLE)
            (tbl.merge_insert("observation_id").when_matched_update_all()
                .when_not_matched_insert_all().execute(data))
        # Lance writes a fragment plus a full manifest per commit, so emitting
        # once per page makes every later commit scan every earlier fragment:
        # 19k rows had spread across 1,467 data files and 670 manifests, and
        # throughput fell 10x with the network idle. Compact periodically.
        self._commits = getattr(self, "_commits", 0) + 1
        if self._commits % 40 == 0:
            tbl.optimize()
        page = s.get("page", 1)
        out = {"emitted": s.get("emitted", 0) + len(rows),
               "log": [f"  emitted {len(rows)} -> {TABLE} ({tbl.count_rows():,} total)"]}
        if page >= s["max_pages"]:
            if parts:
                nxt = s.get("partition_idx", 0) + 1
                out.update({"partition_idx": nxt, "page": 1, "seen_ids": [],
                            "done": nxt >= len(parts)})
            else:
                out["done"] = True
        else:
            out["page"] = page + 1
        return out

    # ---------------- wiring ----------------

    def _needs_heal(self, s: State) -> str:
        if s.get("done"):
            return "stop"
        if s.get("retry_page"):
            return "retry"
        return "heal" if s.get("coverage", 0) < self.contract.coverage_threshold else "ok"

    def _more(self, s: State) -> str:
        return "stop" if s.get("done") else "next"

    def _build(self):
        g = StateGraph(State)
        g.add_node("plan", self.plan)
        g.add_node("fetch", self.fetch)
        g.add_node("detect_shape", self.detect_shape)
        g.add_node("heal", self.heal)
        g.add_node("normalise", self.normalise)
        g.add_node("emit", self.emit)

        g.add_edge(START, "plan")
        g.add_conditional_edges("plan", lambda s: "stop" if s.get("done") else "go",
                                {"go": "fetch", "stop": END})
        g.add_conditional_edges("fetch", lambda s: "stop" if s.get("done") else "go",
                                {"go": "detect_shape", "stop": END})
        g.add_conditional_edges("detect_shape", self._needs_heal,
                                {"heal": "heal", "ok": "normalise",
                                 "retry": "fetch", "stop": END})
        g.add_edge("heal", "normalise")
        g.add_edge("normalise", "emit")
        g.add_conditional_edges("emit", self._more, {"next": "plan", "stop": END})
        return g.compile()

    def run(self, transaction_type: str = "sale", max_pages: int = 3,
            with_images: bool = False, max_images: int = 6) -> State:
        init: State = {
            "source_id": self.contract.source_id,
            "transaction_type": transaction_type,
            "max_pages": max_pages,
            "with_images": with_images,
            "max_images": max_images,
            "run_id": uuid.uuid4().hex[:12],
            "page": 1, "partition_idx": 0, "emitted": 0, "seen_ids": [], "log": [],
        }
        n_parts = max(len(self.contract.partitions or []), 1)
        return self.graph.invoke(
            init, {"recursion_limit": 6 * max_pages * n_parts + 50})
