"""docs/index.html fits a 1920x1080 screen: no tab, chip or story step makes the page scroll.

Runs the page in Chromium (Playwright) against a local copy of docs/. Pages publishes only when this
passes (.github/workflows/pages.yml). Without Playwright and its Chromium the test skips, unless
LAYOUT_REQUIRED=1, as in CI, where a skip would let a scrolling page through.
"""

from __future__ import annotations

import functools
import http.server
import os
import threading
from pathlib import Path

import pytest

DOCS = Path(__file__).parent.parent / "docs"
VIEW = {"width": 1920, "height": 930}  # a 1080p screen minus the browser's own bars
REQUIRED = os.environ.get("LAYOUT_REQUIRED") == "1"
# No visible "Loading…": hidden sections keep their placeholder until their tab is opened.
LOADED = (
    "![...document.querySelectorAll('.empty')]"
    ".some(e => e.offsetParent && /Loading/.test(e.textContent))"
)
# e.g. LAYOUT_CHANNEL=chrome: an installed Chrome instead of Playwright's Chromium
CHANNEL = os.environ.get("LAYOUT_CHANNEL")

try:
    from playwright.sync_api import Error, sync_playwright
except ImportError:
    if REQUIRED:
        raise
    pytest.skip("playwright is not installed", allow_module_level=True)


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


@pytest.fixture(scope="module")
def base():
    handler = functools.partial(Quiet, directory=DOCS)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/"
    server.shutdown()


@pytest.fixture(scope="module")
def page(base):
    with sync_playwright() as p:
        try:
            browser = p.chromium.launch(channel=CHANNEL) if CHANNEL else p.chromium.launch()
        except Error as e:
            if REQUIRED:
                raise
            pytest.skip(f"no Chromium for Playwright: {e}")
        yield browser.new_page(viewport=VIEW)
        browser.close()


def test_read_and_write_exclude_retired_engines_but_keep_gluten(page, base):
    page.goto(base)
    engines = page.evaluate(
        """() => SUITES.map(suite => {
            const rows = ['trino_iceberg', 'starrocks_iceberg', 'pyspark_iceberg', GLUTEN]
                .map(engine => ({test: suite.id, engine, sf: '100', run_type: 'cold'}));
            return groupRuns(rows, suite).map(run => run.engine);
        })"""
    )
    assert engines == [["pyspark_gluten_iceberg"]] * 3


@pytest.mark.parametrize("suite, phase", [("tpcds", "query"), ("etl", "load")])
def test_latest_run_replaces_older_time_even_on_failure(page, base, suite, phase):
    page.goto(base)
    results = page.evaluate(
        """([id, phase]) => {
            const suite = {id, queries: id === 'tpcds' ? 1 : undefined};
            const row = (date, dur, status) => ({
                test: id, phase, engine: 'duckdb_iceberg', sf: '10', run_type: 'cold',
                run_id: date, run_started_at: date, run_url: date, query: '1', dur, status
            });
            const rows = [row('2026-12-02', '12', 'ok'), row('2026-12-01', '30', 'ok')];
            const latest = summarize(rows, suite)[10][0];
            rows.push(row('2026-12-03', '', 'error'));
            return [latest, summarize(rows, suite)[10][0]];
        }""",
        [suite, phase],
    )
    latest, failed = results
    assert (latest["seconds"], latest["url"]) == (12, "2026-12-02")
    assert failed["failed"] and failed["seconds"] is None and failed["url"] == "2026-12-03"


def test_read_totals_require_one_timing_per_expected_query(page, base):
    page.goto(base)
    totals = page.evaluate("""() => {
        const total = ids => summarize(ids.map(query => ({
            test: 'test', engine: 'a', sf: '1', run_id: '1', run_started_at: '2026-12-01',
            run_type: 'cold', phase: 'query', status: 'ok', dur: '2', query,
        })), {id: 'test', queries: 2})[1][0];
        return [[2, 1], [1, 1], [1, 3], [1, 2, 1], [1]].map(total);
    }""")
    assert [r["seconds"] for r in totals] == [4, None, None, None, None]
    assert [r["ok"] for r in totals] == [2, 1, 1, 2, 1]


def test_read_landing_keeps_the_caption_on_write_only(page, base):
    page.goto(base)
    page.wait_for_selector("#chart .sf")
    assert page.evaluate("state.suite") == "read"
    assert page.inner_text("#read-intro") == page.inner_text("#read-intro h2")
    page.goto(f"{base}#etl")
    page.wait_for_selector("#caption")
    page.goto(f"{base}#read")
    page.wait_for_selector("#chart .sf")
    assert page.locator("#caption").is_hidden()


def test_lakehouse_header_keeps_all_subtabs(page, base):
    page.goto(base)
    page.wait_for_selector("#read-intro")
    assert "Lakehouse" not in page.locator("#tabs button").all_inner_texts()
    page.click('header a[href="#lakehouse"]')
    page.wait_for_selector("#timeline")
    tabs = page.locator("#subtabs button")
    assert tabs.all_inner_texts() == [
        "Timeline",
        "Overview",
        "Concurrency",
        "Anatomy",
        "File pruning",
        "Query plans",
        "Engines",
    ]
    tabs.get_by_text("Overview", exact=True).click()
    page.wait_for_selector("#overview")
    assert page.locator("header [aria-current]").inner_text() == "Lakehouse"
    page.go_back()
    page.wait_for_selector("#read-intro")


def test_complex_read_is_one_table_ranked_by_tpch_then_tpcds(page, base):
    page.goto(f"{base}#tpcds")
    page.wait_for_function(LOADED)
    assert page.evaluate("state.suite") == "read"
    page.evaluate("""() => {
        const entry = (engine, seconds) => ({
            engine, seconds, failed: seconds == null,
            started: '2026-12-29', where: 'azure eastus', version: '1.2',
            ok: 11, error: true, failedQuery: 12, url: 'https://example.org/run'});
        data.tpch = {100: [entry('a', 9), entry('b', 5), entry('c', null)]};
        data.tpcds = {100: [entry('c', 7), entry('d', 3), entry('a', 8)]};
        data.sqlbi = {versions: {}, summary: {
            gluten: {count: 50, total: 12300}, polars: {count: 49, total: 5000}}};
        renderRead();
    }""")
    names = page.locator("#chart .sf .nm").all_text_contents()
    assert names == ["b", "a", "d", "c", "Gluten/Velox", "Polars"]
    assert page.locator("#chart .sf th").all_text_contents() == [
        "Engine",
        "TPC-H-like SF100, 22 queries",
        "TPC-DS-like SF100, 99 queries",
        "OSSIE 10M, 50 queries",
    ]
    last = page.locator("#chart .sf tbody tr").nth(3)
    assert last.locator("td").all_inner_texts() == [
        "c",
        "11/22 completed · error",
        "7.0s",
        "No run",
    ]
    last.locator("summary").first.press("Enter")
    details = last.locator(".run").first
    assert "First error: Q12" in details.inner_text()
    assert "Version 1.2" in details.inner_text()
    assert details.locator("a").get_attribute("href") == "https://example.org/run"
    ossie = page.locator("#chart .sf tbody td:last-child")
    assert ossie.all_inner_texts()[-2:] == ["12.3s", "49/50"]
    assert ossie.locator(".track").count() == 1


def test_reports_link_every_filed_issue_and_keep_ossie_routes_separate(page, base):
    page.goto(f"{base}#reports")
    page.wait_for_selector("#reports .dot")
    assert page.evaluate("""() => {
        const mine = data.reports.items.filter(i => i.author === data.reports.reporter);
        const dots = [...document.querySelectorAll('#reports .dot')].map(a => a.href);
        const links = new Set([...document.querySelectorAll('#issues a')].map(a => a.href));
        return mine.every(i => links.has(i.url))
            && new Set(dots).size === dots.length
            && dots.length === mine.filter(i => i.kind === 'issue').length;
    }""")
    page.click('#reports a[href="#ossie-reports"]')
    page.wait_for_selector("#ossie-reports .more-reports a")
    page.goto(f"{base}#ossie")
    page.wait_for_selector("#sqlbi")


def test_production_table_only_lists_benchmarked_engines(page, base):
    page.goto(f"{base}#workload")
    page.wait_for_function(LOADED)
    legs = page.evaluate("Object.keys(data.workload.legs).length")
    assert legs > 0
    assert page.locator("#workload table tbody tr").count() == legs


def settle(page):
    """Wait for the data, then put a Query plans race at its end: its tallest state."""
    page.wait_for_load_state("networkidle")
    page.wait_for_function(LOADED)
    if page.locator("#plans:not([hidden]) #pl-play").count():
        page.wait_for_function("/Skip|Replay/.test(document.getElementById('pl-play').textContent)")
        if "Skip" in page.inner_text("#pl-play"):
            page.click("#pl-play")
    page.wait_for_timeout(150)


def overflow(page, where, failures):
    h, w = page.evaluate(
        "[document.documentElement.scrollHeight - innerHeight,"
        " document.documentElement.scrollWidth - innerWidth]"
    )
    if h > 0:
        failures.append(f"{where}: {VIEW['height'] + h}px tall > {VIEW['height']}px")
    if w > 0:
        failures.append(f"{where}: {VIEW['width'] + w}px wide > {VIEW['width']}px")


def test_no_tab_scrolls_on_a_1080p_screen(base, page):
    page.goto(base)
    tabs = page.evaluate("GROUPS.flatMap(g => g.subs.map(s => s.id))")
    failures = []
    for tab in tabs:
        page.goto("about:blank")
        page.goto(f"{base}#{tab}")
        settle(page)
        overflow(page, tab, failures)
        # Every chip on the tab (scale factors, Iceberg groups, plan stories), re-found each time.
        chips = "#chips button, main > section:not([hidden]) .chips:not([hidden]) button"
        for i in range(page.locator(chips).count()):
            button = page.locator(chips).nth(i)
            label = button.inner_text()
            button.click()
            settle(page)
            overflow(page, f"{tab} › {label}", failures)
        # Every step of a stepped story (Concurrency, Anatomy, File pruning).
        step = page.locator("main > section:not([hidden]) button[id$='-step']")
        for n in range(1, 30):
            if not step.count() or step.is_disabled():
                break
            step.click()
            page.wait_for_timeout(50)
            overflow(page, f"{tab} › step {n}", failures)
    assert not failures, "the page scrolls:\n" + "\n".join(failures)
