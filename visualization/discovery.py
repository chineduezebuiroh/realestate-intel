"""Offline navigation over adapter-resolved markets. No geographic inference."""

from collections import Counter
import csv
import json
from pathlib import Path
import re

from visualization.briefing import COMPLETENESS, STATUS, briefing, completeness
from regime.local_production import GEO_MANIFEST

MACRO_LEVELS = {"county", "cbsa_metro"}
METRIC_SUPPORT = {"zip", "state", "nation"}
LEVELS = {"county": "County", "cbsa_metro": "CBSA metro", "zip": "ZIP"}


def read_rows(path):
    with Path(path).open(encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def parent_links(rows, scope):
    """Only unique included Redfin ZIP → county table IDs within this build."""
    counties = {}
    children = {}
    for r in rows:
        code = r["redfin_code"]
        if not code.isdigit() or r["include_redfin"] != "1":
            continue
        if r["level"] == "county":
            counties.setdefault(code, []).append(r["geo_slug"])
        elif r["level"] == "zip":
            children.setdefault(code, []).append(r)
    links = {}
    by_code = {}
    for r in scope:
        if r["geo_level"] == "zip":
            by_code.setdefault(r["redfin_code"], []).append(r)
    for code, matches in by_code.items():
        if len(matches) != 1 or len(children.get(code, [])) != 1:
            continue
        row, child = matches[0], children[code][0]
        if row["include"] != "1" or row["geo_name"] != child["geo_name"]:
            continue
        parents = re.findall(r"(?:^|;\s*)parent_county_table_id=(\d+)(?=;|$)", row["notes"])
        if len(parents) == 1 and len(counties.get(parents[0], [])) == 1:
            links[child["geo_slug"]] = counties[parents[0]][0]
    return links


def inventory(macro, local_ids, manifest):
    """Reconcile represented Macro IDs and eligible Local IDs before rendering."""
    governed = {}
    codes = {}
    for row in manifest:
        key, level = row["geo_slug"], row["level"]
        if not key or key in governed:
            raise ValueError(f"Missing or duplicate manifest identifier: {key}")
        governed[key] = row
        if level in MACRO_LEVELS | METRIC_SUPPORT:
            for field in ("redfin_code", "census_code"):
                code = row[field]
                if code:
                    identity = level, field, code
                    if identity in codes:
                        raise ValueError(f"Ambiguous {identity}: {codes[identity]}, {key}")
                    codes[identity] = key

    def validate(key):
        if key not in governed:
            raise ValueError(f"Unknown geography: {key}")
        level = governed[key]["level"]
        if not level or not key.endswith("__" + level):
            raise ValueError(f"Unsupported geography level: {key} ({level})")
        return level

    # Validate each artifact independently. A metric support ID is still
    # invalid in an analytical table, even if it also occurs in metric_scores.
    represented = set()
    for name, frame in macro.tables.items():
        ids = frame.loc[frame.date.le(macro.context.cutoff), "geo_id"]
        if ids.isna().any():
            raise ValueError(f"Missing Macro identifier in {name}")
        for key in ids.unique():
            level = validate(key)
            if level in MACRO_LEVELS:
                represented.add(key)
            elif name != "metric_scores" or level not in METRIC_SUPPORT:
                raise ValueError(f"Unsupported geography level in {name}: {key} ({level})")

    local_ids = list(local_ids)
    eligible = set(local_ids)
    if len(eligible) != len(local_ids):
        raise ValueError("Missing or duplicate Local identifier")
    if represented & eligible:
        raise ValueError("Ambiguous model identifiers")
    for key in eligible:
        if validate(key) != "zip":
            raise ValueError(f"Unsupported Local geography: {key}")
    return [governed[key] for key in sorted(represented | eligible)]


def render_workspace(macro, local, *, synthetic=False):
    cutoff = macro.context.cutoff
    if local.context.cutoff != cutoff:
        raise ValueError("Different reporting cutoffs")
    manifest = read_rows(GEO_MANIFEST)
    rows = inventory(macro, local.catalog.index, manifest)
    metrics = macro.tables["metric_scores"]
    measured = set(metrics.loc[metrics.date.le(cutoff), "geo_id"])
    excluded = Counter(r["level"] for r in manifest
                       if r["geo_slug"] in measured and r["level"] in METRIC_SUPPORT)
    support = ", ".join(
        f"{excluded[level]} {label}{'' if excluded[level] == 1 else 's'}"
        for level, label in (("zip", "ZIP"), ("state", "state"), ("nation", "nation"))
    )
    parents = parent_links(rows, read_rows("config/geo_scope_local.csv"))
    records, markets = [], []
    for row in sorted(rows, key=lambda r: (r["level"], r["geo_name"], r["geo_slug"])):
        key, level = row["geo_slug"], row["level"]
        if level == "zip":
            market = local.market(key)
            evidence = not market.evidence["source_metrics"].empty
        else:
            market = macro.catalog_market(key, row["geo_name"])
            evidence = key in measured
        markets.append(market)
        records.append(dict(
            id=key, name=market.name, model=market.context.scale.title(), level=LEVELS[level],
            status=STATUS[market.availability], current=market.current is not None,
            completeness=completeness(market), evidence=evidence, cutoff=str(cutoff.date()), parent=parents.get(key), page=briefing(market),
        ))
    synthetic |= any(bool(m.context.metadata.get("synthetic_fixture")) for m in markets)
    root = Path(__file__).parent
    css = (root / "briefing.css").read_text() + (root / "discovery.css").read_text()
    script = (root / "discovery.js").read_text()
    data = json.dumps(records, ensure_ascii=False).replace("<", r"\u003c")
    warning = "<aside>Synthetic fixtures · Interface review only · No real market conditions</aside>" if synthetic else ""
    html = f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Market workspace · Real Estate Intel</title><style>{css}</style>
<body><header><div><b>Real Estate Intel</b><span>Offline review</span><small>Reporting cutoff · {cutoff:%d %B %Y}</small></div></header>
{warning}<main>
<nav class="toolbar"><a href="#home">Home</a><a href="#explore">Explore</a>
<a href="#watch">Watchlist</a><a href="#compare">Compare availability</a>
<input id="query" type="search" placeholder="Search markets or IDs" aria-label="Search markets"></nav>
<details id="geography"><summary>Browse geography</summary><div id="tree"></div></details>
<p class="note">Macro and Local use different scales. Scores cannot be compared across models.</p>
<div id="home"><h1>Market workspace</h1><div id="coverage"></div>
<p class="note">Evidence through cutoff counts geography-specific Macro metric scores or Local source metric rows. Classification requires an assignment at cutoff. Completeness checks configured axis dimensions and metrics, independently of input age.</p>
<p class="note" id="support">Macro metric evidence outside the Macro market count · {support}.
Local ZIP coverage uses Local evidence only.</p>
<h2 id="watch">Watchlist</h2><div id="saved"></div></div>
<div id="explore" hidden><h1>Explore markets</h1>
<p>Catalog view · Verified map coordinates and boundaries unavailable.</p>
<div class="filters"><select id="model" aria-label="Model"><option value="">All models</option><option>Macro</option><option>Local</option></select>
<select id="level" aria-label="Level"><option value="">All levels</option></select>
<select id="completeness" aria-label="Evidence completeness"><option value="">All evidence states</option></select>
<select id="status" aria-label="Classification"><option value="">All classifications</option></select>
<label><input type="checkbox" id="only"> Watchlist only</label><button id="clear">Reset filters</button></div>
<p id="count" role="status"></p><div id="results"></div></div>
<div id="compare" hidden><h1>Compare availability</h1>
<p>Evidence covers observations through the reporting cutoff. Classification and driver completeness apply to the cutoff month only.</p>
<div id="comparison"></div><p id="guidance"></p><a href="#explore">Explore markets →</a></div>
<div id="detail" hidden><div id="context"></div><label><input type="checkbox" id="precision"> Full precision</label><div id="page"></div></div>
<p id="storage" role="status"></p></main>
<script>const markets = {data};
const evidenceLabels = {json.dumps(COMPLETENESS)};
{script}</script></body></html>"""
    return html, markets
