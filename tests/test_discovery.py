import json
import pytest

from scripts.build_market_briefing import build
from test_market_briefing import macro_run, local_run, MONTH, hashes
from visualization.briefing import briefing, completeness, COMPLETENESS, STATUS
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
        assert r["completeness"] == completeness(m)
        assert COMPLETENESS[r["completeness"]] in r["page"].split("</section>")[0]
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
            dc = "district_of_columbia_dc__county"
            zip_id = "20019_district_of_columbia_dc__zip"
            never = "20002_district_of_columbia_dc__zip"

            def fits(selector):
                page.wait_for_selector(selector)
                assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")

            def direct(fragment, selector):
                page.goto(url + "#" + fragment)
                page.reload()
                fits(selector)

            def check_driver_alignment():
                axes = page.locator("#page details.axis")
                assert axes.count() == 2
                for axis in axes.all():
                    axis.locator("summary").click()
                    assert not axis.locator("table").is_visible()
                    axis.locator("summary").click()
                    assert axis.locator(".metric").first.is_visible()
                for exact in (False, True):
                    page.locator("#precision").set_checked(exact)
                    fits("#page .axis table")
                    layouts = axes.evaluate_all("""axes => axes.map(axis => {
                        const box = axis.querySelector('.scroll');
                        const rows = [...axis.querySelectorAll('tr')];
                        return {
                            scroll: box.scrollWidth > box.clientWidth,
                            clipped: rows.some(row => [...row.cells].some(c => c.scrollWidth > c.clientWidth)),
                            bounds: rows.map(row => [...row.cells].map(cell => {
                                const {left, right} = cell.getBoundingClientRect();
                                return [left, right];
                            }))
                        };
                    })""")
                    reference = layouts[0]["bounds"][0]
                    assert len(reference) == 5
                    for layout in layouts:
                        assert not layout["clipped"]
                        assert layout["scroll"] == (width == 390 or exact)
                        assert all(row == reference for row in layout["bounds"])
                page.uncheck("#precision")

            direct("home", "#home")
            page.evaluate('document.querySelectorAll("#geography, #tree details").forEach(d => d.open=true)')
            links = page.locator("#tree a").evaluate_all("links => links.map(a => a.hash.slice(1))")
            assert len(links) == len(set(links)) == 140
            assert set(links) == set(page.evaluate("markets.map(m => m.id)"))
            assert page.locator(f'#tree details details:has(a[href="#{dc}"]) a[href="#{zip_id}"]').count() == 1
            assert "represented markets" in page.inner_text("#coverage")
            assert page.locator("#coverage section").first.locator(".breakdown b").all_text_contents() == [
                "0", "1", "0", "0"]
            assert page.locator("#coverage section").last.locator(".breakdown b").all_text_contents() == [
                "1", "1", "1", "136"]
            page.evaluate("""localStorage.setItem('realestate-intel.watch.v1', '["retired"]')""")
            direct("compare", "#compare")
            assert "Watch two markets" in page.inner_text("#guidance")
            direct("compare/" + never, "#comparison .market")
            assert "Watch another" in page.inner_text("#guidance")
            assert "Never classified" in page.inner_text("#comparison")
            assert "No evidence through cutoff" in page.inner_text("#comparison")
            assert page.inner_text("#comparison .completeness") == "Evidence unavailable"
            direct(dc, "#context")
            check_driver_alignment()
            assert page.get_attribute("#context button", "aria-pressed") == "false"
            page.click("#context button")
            assert page.inner_text("#page .completeness") == "Partial evidence"
            page.click("nav a[href='#watch']")
            fits("#saved .completeness")
            assert page.inner_text("#saved .completeness") == "Partial evidence"
            direct("explore", "#explore")
            for state, count in (("partial", 2), ("complete", 1), ("unknown", 1), ("unavailable", 136)):
                page.select_option("#completeness", state)
                assert page.locator("#results .market").count() == count
                assert set(page.locator("#results .completeness").all_text_contents()) == {COMPLETENESS[state]}
            page.select_option("#completeness", "complete")
            page.fill("#query", "20019")
            page.select_option("#model", "Local")
            page.select_option("#level", "ZIP")
            page.select_option("#status", STATUS["current"])
            page.click("#results a")
            check_driver_alignment()
            assert page.inner_text("#page .completeness") == "Complete evidence"
            page.click("#context > a")
            fits("#comparison .market")
            assert page.url.endswith("#compare/" + zip_id)
            cards = page.locator("#comparison .market")
            assert cards.count() == 2
            assert page.locator("#comparison .completeness").all_text_contents() == [
                "Complete evidence", "Partial evidence"]
            for card, model, level in zip(cards.all(), ["Local", "Macro"], ["ZIP", "County"]):
                assert card.locator("dd").all_text_contents() == [
                    model, level, "Available through cutoff", STATUS["current"], "2025-08-31"]
            page.click("#comparison button")
            assert cards.count() == 2
            page.go_back()
            fits("#context")
            assert page.get_attribute("#context button", "aria-pressed") == "true"
            page.go_back()
            fits("#results a")
            assert page.input_value("#completeness") == "complete"
            assert [page.input_value("#" + k) for k in ("query", "model", "level", "status")] == [
                "20019", "Local", "ZIP", STATUS["current"]]
            assert page.get_attribute("#results button", "aria-pressed") == "true"
            page.go_forward()
            fits("#detail")
            page.go_forward()
            fits("#compare")
            cards.last.locator("button").click()
            assert cards.count() == 1
            cards.first.locator("button").click()
            assert cards.count() == 1 and "Selected market" in cards.first.text_content()
            page.click("nav a[href='#home']")
            fits("#saved a")
            assert page.locator("#saved button").count() == 0
            page.add_init_script("""Object.defineProperty(window, 'localStorage', {
                get() { throw new DOMException('Denied', 'SecurityError'); }
            })""")
            direct("compare", "#compare")
            assert "session only" in page.inner_text("#storage")
            page.click("nav a[href='#home']")
            fits("#home")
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


def test_macro_inventory(macro_run):
    import pandas as pd
    from visualization.discovery import inventory, read_rows, GEO_MANIFEST
    from visualization.regime_snapshot import NATIONAL_GEO_ID
    from visualization.macro import MacroAdapter
    from scripts.build_macro_regime_site import DC_GEO_ID

    adapter = MacroAdapter(macro_run, MONTH)
    manifest = read_rows(GEO_MANIFEST)
    county = next(r for r in manifest if r["geo_slug"] == DC_GEO_ID)
    metro = next(r["geo_slug"] for r in manifest if r["level"] == "cbsa_metro")
    other = next(r["geo_slug"] for r in manifest if r["level"] == "county" and r != county)
    cutoff = adapter.context.cutoff
    # Scope spans repeated evidence, national support, a history-only county,
    # and a metro without assignments. A future-only unknown ID is out of scope.
    adapter.tables["metric_scores"] = pd.DataFrame({
        "geo_id": [metro, metro, NATIONAL_GEO_ID, "future"],
        "date": [cutoff, cutoff, cutoff, cutoff + pd.Timedelta(days=1)],
    })
    history = adapter.tables["regime_assignments"]
    old = history[history.date.lt(cutoff)].head(1).assign(geo_id=other)
    adapter.tables["regime_assignments"] = pd.concat([history, old])
    assert {r["geo_slug"] for r in inventory(adapter, [], manifest)} == {DC_GEO_ID, metro, other}
    assert adapter.catalog_market(metro, metro).availability == "never_classified"
    assert adapter.catalog_market(other, other).availability == "historical_only"
    with pytest.raises(ValueError, match="duplicate"):
        inventory(adapter, [], manifest + [county])
    with pytest.raises(ValueError, match="Ambiguous"):
        inventory(adapter, [], manifest + [dict(county, geo_slug="alias__county")])
    with pytest.raises(ValueError, match="Ambiguous"):
        inventory(adapter, [metro], manifest)
    for bad, reason in [("unknown", "Unknown"), (None, "Missing"),
                        (next(r["geo_slug"] for r in manifest if r["level"] == "region"), "Unsupported")]:
        adapter.tables["metric_scores"].loc[0, "geo_id"] = bad
        with pytest.raises(ValueError, match=reason):
            inventory(adapter, [], manifest)


@pytest.fixture
def mixed_scope(macro_run, local_run):
    """Reproduce August's ID sets in memory with synthetic observations only."""
    import pandas as pd
    from scripts.build_macro_regime_site import DC_GEO_ID
    from visualization.discovery import GEO_MANIFEST, read_rows
    from visualization.macro import MacroAdapter

    macro = MacroAdapter(macro_run, MONTH)
    local = LocalAdapter(local_run, MONTH)
    manifest = read_rows(GEO_MANIFEST)
    levels = {r["geo_slug"]: r["level"] for r in manifest}
    markets = {k for k, v in levels.items() if v in ("county", "cbsa_metro")}
    # Include a ZIP with no Local evidence and omit a current Local ZIP.
    current = next(k for k in local.catalog.index if k.startswith("20019_"))
    overlaps = sorted(set(local.catalog.index) - {current})[:120]
    support = set(overlaps) | {k for k, v in levels.items() if v in ("state", "nation")}
    for name, frame in macro.tables.items():
        expected = markets | support if name == "metric_scores" else markets
        old = frame[frame.geo_id.eq(DC_GEO_ID) & frame.date.lt(macro.context.cutoff)].iloc[[0]]
        missing = sorted(expected - set(frame.geo_id))
        extra = old.loc[old.index.repeat(len(missing))].assign(geo_id=missing)
        macro.tables[name] = pd.concat([frame, extra], ignore_index=True)
        assert set(macro.tables[name].geo_id) == expected
    return macro, local, manifest


def test_mixed_scope_workspace(mixed_scope, local_run, tmp_path):
    from scripts.check_workspace_inventory import reconcile
    from visualization.discovery import render_workspace
    from scripts.build_macro_regime_site import DC_GEO_ID

    macro, local, manifest = mixed_scope
    html, markets = render_workspace(macro, local, synthetic=True)
    rows = json.loads(html.split("const markets = ")[1].split(";\n")[0])
    assert len(markets) == len(rows) == len({r["id"] for r in rows}) == 366
    assert {r["id"] for r in rows if r["model"] == "Local"} == set(local.catalog.index)
    assert {r["id"] for r in rows if r["model"] == "Macro"} == {
        r["geo_slug"] for r in manifest if r["level"] in ("county", "cbsa_metro")
    }
    assert [r["id"] for r in rows if r["model"] == "Macro" and r["current"]] == [DC_GEO_ID]
    assert "120 ZIPs, 5 states, 1 nation" in html
    for prefix, overlap in [("20002_", True), ("20019_", False)]:
        row = next(r for r in rows if r["id"].startswith(prefix))
        assert (row["id"] in set(macro.tables["metric_scores"].geo_id)) == overlap
        assert row["page"] == briefing(local.market(row["id"]))
        assert row["evidence"] == (not overlap)

    # Exercise the independent Mac gate against temporary synthetic projections.
    for name, frame in macro.tables.items():
        frame[["geo_id", "date"]].to_parquet(tmp_path / f"{name}.parquet", index=False)
    output = tmp_path / "mixed.html"
    output.write_text(html, encoding="utf-8")
    assert reconcile(tmp_path, local_run, output, macro.context.cutoff) == sum(
        r["current"] for r in rows if r["model"] == "Local"
    )
    altered = tmp_path / "altered.html"
    altered.write_text(html.replace('"current": true', '"current": false', 1), encoding="utf-8")
    with pytest.raises(AssertionError):
        reconcile(tmp_path, local_run, altered, macro.context.cutoff)


def test_analytical_scope_rejects_support_ids(mixed_scope):
    from visualization.discovery import inventory

    macro, local, manifest = mixed_scope
    for name in ("regime_assignments", "coordinates", "axis_scores", "dimension_scores"):
        frame = macro.tables[name]
        original = frame.at[0, "geo_id"]
        for level in ("zip", "state", "nation", "region"):
            frame.at[0, "geo_id"] = next(r["geo_slug"] for r in manifest if r["level"] == level)
            with pytest.raises(ValueError, match="Unsupported"):
                inventory(macro, local.catalog.index, manifest)
        frame.at[0, "geo_id"] = original
    for level in ("zip", "state", "nation"):
        key = next(k for k in macro.tables["metric_scores"].geo_id if k.endswith("__" + level))
        with pytest.raises(ValueError, match="Unknown"):
            inventory(macro, [], [r for r in manifest if r["geo_slug"] != key])


def test_local_driver_coverage(local_run):
    adapter = LocalAdapter(local_run, MONTH)
    by_zip = {key[:5]: key for key in adapter.catalog.index}
    complete, partial, old, absent = [
        adapter.market(by_zip[code]) for code in ("20019", "20001", "20020", "20002")
    ]
    assert [completeness(m) for m in (complete, partial, old, absent)] == [
        "complete", "partial", "unknown", "unavailable"]
    assert complete.freshness["axis_coverage"]["demand"] == {
        "configured": 2, "available": 2, "available_weight": 1.0}
    assert partial.freshness["axis_coverage"]["demand"] == {
        "configured": 2, "available": 1, "available_weight": .7}
    header = briefing(partial).split("</section>")[0]
    for text in ("Currently classified", "Partial evidence", "Oldest contributing input",
                 "1 of 2 dimensions", "Available configured weight · 0.7", "Missing Affordability",
                 "Price-to-income ratio", "renormalizes"):
        assert text in header
    assert "Partial evidence" not in briefing(old) + briefing(absent)
    assert "Historical classification only" in briefing(old)
    assert "Never classified" in briefing(absent)


def test_invalid_local_weight_is_not_a_gap(local_run):
    from visualization.local import local_coverage

    adapter = LocalAdapter(local_run, MONTH)
    current = adapter.market(next(key for key in adapter.catalog.index if key.startswith("20019_")))
    bad = current.dimensions.assign(dimension_weight=.25)
    with pytest.raises(ValueError, match="configured weight"):
        local_coverage(bad, current.metrics, adapter.axes, adapter.members)
