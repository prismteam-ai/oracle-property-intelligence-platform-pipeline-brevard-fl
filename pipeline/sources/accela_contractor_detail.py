"""Contractor identity from Accela permit detail pages.

The bulk CSV export used by `pipeline.sources.accela` has no contractor column
-- confirmed by inspecting it directly, not assumed. Contractor identity does
exist per record, but only on the permit's own detail page, under a "Record
Info" tab that loads via an AJAX postback, in a block labelled "Licensed
Professional:" (not "Contractor" -- the advanced-search form's field names
("Contractor License Number", "Contractor Last Name", "Contractor Business
Name") describe what you can search BY, not how the result renders).

Scope: fetching this for every permit (434k+) would mean 400k+ individual page
loads against a county government portal for no proportional benefit. This
extractor is deliberately bounded to a caller-supplied permit-number list --
in practice, the open roofing permits, which is what the README's own demo
transcript asks about ("open roofing permits ... including contractor").
"""
from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin

from pipeline import config as C

ORIGIN = "https://aca-prod.accela.com"
SEARCH_URL = f"{ORIGIN}/BREVARD/Cap/CapHome.aspx?module=Building&TabName=Building"
SOURCE_SYSTEM = "ACCELA_ACA_BREVARD_CONTRACTOR_DETAIL"

PERMIT_NUM_SEL = "#ctl00_PlaceHolderMain_generalSearchForm_txtGSPermitNumber"
SEARCH_SEL = "#ctl00_PlaceHolderMain_btnNewSearch"
PERMIT_LINK_SEL = "a[id$='_hlPermitNumber']"
RECORD_INFO_SEL = "a:has-text('Record Info')"

# A first pass at CONCURRENCY=4 with no pacing tripped Cloudflare's rate
# limiter after ~60 permits (HTTP "Error 1015", a temporary IP ban) -- the
# fetch itself "succeeded" (200, real HTML), it just wasn't the permit page
# any more, and nothing before this checked for that. Confirmed directly:
# 469 of 530 "found" responses in that run were actually the block page.
CONCURRENCY = 2
REQUEST_DELAY_MS = 1800   # pacing between requests, per worker
BLOCK_MARKERS = ("Error 1015", "Cloudflare Ray ID", "temporarily from accessing")

# A backlog larger than this is spread across subsequent scheduled runs
# rather than fetched in one pass -- consistent with this pipeline's
# incremental-ingestion design elsewhere, and the direct reason the previous
# run got rate-limited: 538 permits in one pass, at any concurrency, is more
# than the portal tolerates from one IP in one sitting.
DEFAULT_MAX_NEW_PER_RUN = int(os.environ.get("CONTRACTOR_MAX_NEW_PER_RUN", "80"))


def _is_blocked(text: str) -> bool:
    return any(m in text for m in BLOCK_MARKERS)


async def _fetch_one(page, permit_number: str) -> dict:
    await page.goto(SEARCH_URL, wait_until="domcontentloaded", timeout=60_000)
    await page.wait_for_selector(PERMIT_NUM_SEL, timeout=30_000)
    await page.fill(PERMIT_NUM_SEL, permit_number)
    await page.click(SEARCH_SEL)
    try:
        await page.wait_for_load_state("networkidle", timeout=30_000)
    except Exception:
        pass
    await page.wait_for_timeout(1200)

    text = await page.inner_text("body")
    if _is_blocked(text):
        raise RuntimeError("rate-limited (Cloudflare 1015)")

    if "CapDetail.aspx" not in page.url:
        # More than one match: a results grid, not an auto-redirect. Click
        # into the row for this permit.
        link = await page.query_selector(PERMIT_LINK_SEL)
        if not link:
            return {"permit_number": permit_number, "found": False, "detail_text": None}
        href = await link.get_attribute("href")
        await page.goto(urljoin(ORIGIN, href), wait_until="networkidle", timeout=60_000)
        text = await page.inner_text("body")
        if _is_blocked(text):
            raise RuntimeError("rate-limited (Cloudflare 1015)")

    # An exact single-permit-number match auto-redirects straight past the
    # results grid to CapDetail.aspx, and its Application Details content is
    # already rendered -- no separate "Record Info" click needed there. Only
    # click it if the content isn't already present (e.g. reached via the
    # multi-match branch above, or a page variant that renders it lazily).
    if "Licensed Professional:" not in text and "Applicant:" not in text:
        record_info = await page.query_selector(RECORD_INFO_SEL)
        if record_info:
            await record_info.click()
            await page.wait_for_timeout(1500)
            text = await page.inner_text("body")
            if _is_blocked(text):
                raise RuntimeError("rate-limited (Cloudflare 1015)")

    return {"permit_number": permit_number, "found": True, "detail_text": text}


async def _worker(browser, permit_numbers: list[str], results: list[dict],
                  sem: asyncio.Semaphore) -> None:
    ctx = await browser.new_context()
    page = await ctx.new_page()
    for pn in permit_numbers:
        async with sem:
            record = None
            for attempt in range(3):
                try:
                    record = await _fetch_one(page, pn)
                    break
                except Exception as exc:
                    record = {"permit_number": pn, "found": False,
                             "detail_text": None,
                             "error": f"{type(exc).__name__}: {exc}"[:200]}
                    blocked = "rate-limited" in str(exc)
                    if attempt < 2:
                        # A block needs real recovery time, not a quick retry
                        # into the same still-active window.
                        await page.wait_for_timeout(30_000 if blocked else 2000)
            results.append(record)
            await page.wait_for_timeout(REQUEST_DELAY_MS)
    await ctx.close()


async def extract_async(permit_numbers: list[str], out_path: Path,
                        max_new: int | None = None) -> dict:
    from playwright.async_api import async_playwright

    out_path.parent.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc)

    # Incremental: a permit already harvested (found or genuinely not-found)
    # doesn't need re-fetching every run. Only the newly-relevant subset --
    # e.g. a permit that just opened -- costs anything on a repeat run.
    existing: dict[str, dict] = {}
    if out_path.exists():
        for line in out_path.read_text().splitlines():
            if not line.strip():
                continue
            rec = json.loads(line)
            # A cache written before block-detection existed may hold a
            # "found: true" block page rather than real content -- don't
            # trust those as done, or they never get retried.
            if rec.get("found") and _is_blocked(rec.get("detail_text") or ""):
                continue
            existing[rec["permit_number"]] = rec
    to_fetch = [pn for pn in permit_numbers if pn not in existing]
    max_new = DEFAULT_MAX_NEW_PER_RUN if max_new is None else max_new
    deferred = to_fetch[max_new:] if max_new >= 0 else []
    to_fetch = to_fetch[:max_new] if max_new >= 0 else to_fetch

    results: list[dict] = []
    sem = asyncio.Semaphore(CONCURRENCY)
    if to_fetch:
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True)
            # Split across a handful of concurrent workers, each owning its
            # own browser context (independent __VIEWSTATE per worker).
            chunks: list[list[str]] = [[] for _ in range(CONCURRENCY)]
            for i, pn in enumerate(to_fetch):
                chunks[i % CONCURRENCY].append(pn)
            await asyncio.gather(*(
                _worker(browser, chunk, results, sem) for chunk in chunks if chunk
            ))
            await browser.close()

    merged = {**existing, **{r["permit_number"]: r for r in results}}
    # Keep the cache scoped to what's actually still relevant, so it doesn't
    # grow forever as the open-roofing-permit set shifts week to week.
    kept = {pn: merged[pn] for pn in permit_numbers if pn in merged}

    tmp = out_path.with_suffix(".tmp")
    with tmp.open("w") as fh:
        for r in kept.values():
            fh.write(json.dumps(r) + "\n")
    tmp.rename(out_path)

    found = sum(1 for r in results if r.get("found"))
    return {
        "source_system": SOURCE_SYSTEM,
        "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "requested": len(permit_numbers),
        "fetched_this_run": len(to_fetch),
        "found_this_run": found,
        "cached_from_prior_runs": len(permit_numbers) - len(to_fetch) - len(deferred),
        "deferred_to_next_run": len(deferred),
        "out_path": str(out_path),
    }


def extract(permit_numbers: list[str], out_path: Path | None = None,
           max_new: int | None = None) -> dict:
    if not permit_numbers:
        return {"source_system": SOURCE_SYSTEM, "requested": 0, "found": 0,
                "not_found": 0, "out_path": None}
    out_path = out_path or (C.RAW / "accela_contractors" / "contractors.ndjson")
    return asyncio.run(extract_async(permit_numbers, out_path, max_new=max_new))


if __name__ == "__main__":
    import sys
    pns = sys.argv[1:] or ["24BC00663"]
    print(json.dumps(extract(pns), indent=2))
