import json
import pytest

from scripts.build_market_briefing import build
from test_market_briefing import macro_run, local_run, MONTH, hashes
from visualization.briefing import briefing, STATUS
from visualization.local import LocalAdapter


def test_workspace(tmp_path, macro_run, local_run):
    before = hashes(macro_run) | hashes(local_run)
    output = tmp_path / "workspace.html"

    def write(path):
        return build(macro_run, local_run, MONTH, path, workspace=True)

    selected = write(output)
    html = output.read_text()
    write(tmp_path / "again.html")
    assert html == (tmp_path / "again.html").read_text()
    assert "Synthetic fixtures" in html and "https://" not in html
    rows = json.loads(html.split("const markets = ")[1].split(";\n")[0])
    catalog = LocalAdapter(local_run, MONTH).catalog
    assert {r["id"] for r in rows if r["model"] == "Local"} == set(catalog.index)
    assert len(rows) == len(selected) == 140
    assert {r["status"] for r in rows} == set(STATUS.values())
    for r, m in zip(rows, selected):
        assert r["id"] == m.geo_id and r["page"] == briefing(m)
        assert r["status"] == STATUS[m.availability]
        assert m.context.manifest_sha256 in r["page"]
        assert r["current"] == (m.current is not None)
        if r["id"].startswith("20019_"):
            assert r["parent"] == "district_of_columbia_dc__county"
        if r["id"].startswith("208"):
            assert r["parent"] is None
    with pytest.raises(FileExistsError):
        write(output)
    with pytest.raises(ValueError, match="immutable"):
        write(local_run / "workspace.html")
    assert before == hashes(macro_run) | hashes(local_run)


def test_offline_browser(tmp_path, macro_run, local_run):
    from shutil import which
    playwright = pytest.importorskip("playwright.sync_api")
    if not which("chromium"):
        pytest.skip("Requires Chromium")
    path = tmp_path / "workspace.html"
    build(macro_run, local_run, MONTH, path, workspace=True)
    with playwright.sync_playwright() as pw:
        browser = pw.chromium.launch(executable_path=which("chromium"))
        for width in (390, 1280):
            page = browser.new_page(viewport={"width": width, "height": 880}, offline=True)
            errors = []
            page.on("pageerror", lambda e: errors.append(str(e)))
            page.set_default_timeout(3000)
            url = "https://offline.invalid/workspace.html"
            page.route(url, lambda route: route.fulfill(path=path, content_type="text/html"))
            page.goto(url)
            assert page.locator("header small").is_visible()
            assert page.locator("#coverage section").count() == 2
            page.fill("#query", "20019")
            page.wait_for_selector("#results .market")
            assert page.locator("#results .market").count() == 1
            page.click("#results button")
            page.click("#results a")
            page.wait_for_selector("#page .current")
            page.click("#precision")
            assert page.evaluate("document.body.scrollWidth <= innerWidth")
            page.click("#context summary")
            page.click("#context details a")
            page.wait_for_selector("#page h1:text('District of Columbia, DC')")
            page.click("#context button")
            page.click("nav a[href='#watch']")
            page.wait_for_selector("#saved .market")
            page.reload()
            assert page.locator("#saved .market").count() == 2
            page.click("#saved button")
            assert page.locator("#saved .market").count() == 1
            page.click("nav a[href='#explore']")
            page.click("#clear")
            page.select_option("#model", "Local")
            assert page.locator("#results .market").count() == 139
            for status in ("historical_only", "never_classified"):
                page.select_option("#status", STATUS[status])
                page.locator("#results a").first.click()
                page.wait_for_selector("#page h2:text('No current regime')")
                assert not page.locator("#page .current").count()
                assert page.evaluate("document.body.scrollWidth <= innerWidth")
                page.go_back()
                page.wait_for_selector("#results a")
            assert not errors
            page.close()
        browser.close()


def test_unverified_parent_is_omitted():
    from visualization.discovery import parent_links

    county = dict(level="county", geo_slug="parent", redfin_code="436", include_redfin="1")
    child = dict(level="zip", geo_slug="child", redfin_code="7764", include_redfin="1", geo_name="ZIP")
    scope = dict(geo_level="zip", geo_name="ZIP", redfin_code="7764", include="1",
                 notes="parent_county_table_id=436")
    rows = [county, child]
    assert parent_links(rows, [scope]) == {"child": "parent"}
    assert not parent_links(rows, [scope, scope])
    assert not parent_links(rows, [dict(scope, notes="county=DC")])
    assert not parent_links(rows, [dict(scope, include="0")])
    assert not parent_links(rows + [dict(county, geo_slug="other")], [scope])


def test_macro_without_current(macro_run):
    from visualization.macro import MacroAdapter
    from scripts.build_macro_regime_site import DC_GEO_ID

    adapter = MacroAdapter(macro_run, "2030-01")
    old = adapter.catalog_market(DC_GEO_ID, "DC")
    assert old.availability == "historical_only" and not old.current
    assert "No current regime" in briefing(old)
    early = MacroAdapter(macro_run, "1900-01").catalog_market(DC_GEO_ID, "DC")
    assert early.availability == "never_classified" and early.trajectory.empty
