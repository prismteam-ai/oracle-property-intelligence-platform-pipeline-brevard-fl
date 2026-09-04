"""Accela Citizen Access permit extractor for Brevard County.

Brevard's own portals (brevardfl.gov, BASS) and BCPAO sit behind Cloudflare and
refuse automated traffic, but Accela's hosted Citizen Access does not. It is an
ASP.NET WebForms app, so a real browser is required: the date fields are masked
inputs pre-filled with a default, and the search posts an encrypted __VIEWSTATE.

The grid shows 10 rows a page, but the "Download results" export returns the
whole result set as CSV -- 23,995 records for a one-year window in testing. So
we export one calendar year at a time rather than paginating.
"""
from __future__ import annotations

import asyncio
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from pipeline import config as C

URL = ("https://aca-prod.accela.com/BREVARD/Cap/CapHome.aspx"
       "?module=Building&TabName=Building")
SOURCE_SYSTEM = "ACCELA_ACA_BREVARD"

START_SEL = "#ctl00_PlaceHolderMain_generalSearchForm_txtGSStartDate"
END_SEL = "#ctl00_PlaceHolderMain_generalSearchForm_txtGSEndDate"
SEARCH_SEL = "#ctl00_PlaceHolderMain_btnNewSearch"
EXPORT_SEL = ("#ctl00_PlaceHolderMain_dgvPermitList_gdvPermitList"
              "_gdvPermitListtop4btnExport")

# The date inputs are masked and arrive pre-populated; page.fill() appends to the
# existing value and yields "08/28/202101/01/2024", which the server rejects as
# an invalid DateTime. Set .value through the native setter instead.
_SET_VALUE = """([sel, val]) => {
  const el = document.querySelector(sel);
  const setter = Object.getOwnPropertyDescriptor(
      window.HTMLInputElement.prototype, 'value').set;
  setter.call(el, val);
  el.dispatchEvent(new Event('input', {bubbles: true}));
  el.dispatchEvent(new Event('change', {bubbles: true}));
  return el.value;
}"""


async def _export_window(page, start: str, end: str, dest: Path) -> int:
    await page.goto(URL, wait_until="domcontentloaded", timeout=120_000)
    await page.wait_for_selector(START_SEL, timeout=60_000)
    await page.evaluate(_SET_VALUE, [START_SEL, start])
    await page.evaluate(_SET_VALUE, [END_SEL, end])
    await page.click(SEARCH_SEL)
    try:
        await page.wait_for_load_state("networkidle", timeout=120_000)
    except Exception:
        pass
    await page.wait_for_timeout(2500)

    if not await page.query_selector(EXPORT_SEL):
        return 0                      # no export control => no results
    async with page.expect_download(timeout=300_000) as dl:
        await page.click(EXPORT_SEL)
    await (await dl.value).save_as(dest)
    with dest.open(encoding="utf-8-sig") as fh:
        return sum(1 for _ in csv.DictReader(fh))


async def extract_async(years: list[int], out_dir: Path) -> dict:
    from playwright.async_api import async_playwright

    out_dir.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc)
    per_year: dict[str, int] = {}

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True)
        ctx = await browser.new_context(accept_downloads=True)
        page = await ctx.new_page()
        for yr in years:
            dest = out_dir / f"permits-{yr}.csv"
            if dest.exists() and dest.stat().st_size > 0:
                with dest.open(encoding="utf-8-sig") as fh:
                    per_year[str(yr)] = sum(1 for _ in csv.DictReader(fh))
                continue
            n = -1
            for attempt in range(3):
                try:
                    n = await _export_window(
                        page, f"01/01/{yr}", f"12/31/{yr}", dest)
                except Exception as exc:        # one bad year must not kill the run
                    print(f"  year {yr} attempt {attempt + 1} failed: "
                          f"{type(exc).__name__}: {exc}"[:200])
                    n = -1
                # A zero is ambiguous -- genuinely empty, or a portal hiccup.
                # Retry it; only a repeated zero is believed.
                if n > 0:
                    break
                if attempt < 2:
                    await page.wait_for_timeout(5000)
            per_year[str(yr)] = n
        await browser.close()

    return {
        "source_system": SOURCE_SYSTEM,
        "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "years": years,
        "records_per_year": per_year,
        "records_total": sum(v for v in per_year.values() if v > 0),
        "years_failed": [y for y, v in per_year.items() if v < 0],
        "out_dir": str(out_dir),
    }


def extract(years: list[int] | None = None, out_dir: Path | None = None) -> dict:
    years = years or list(range(2000, datetime.now().year + 1))
    return asyncio.run(extract_async(years, out_dir or (C.RAW / "accela")))


if __name__ == "__main__":
    import sys
    yrs = [int(a) for a in sys.argv[1:]] or None
    print(json.dumps(extract(years=yrs), indent=2))
