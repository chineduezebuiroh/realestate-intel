"""Static market briefings. Only adapter presentation objects enter this layer."""

from html import escape
from pathlib import Path

from visualization.briefing_charts import BREAK_COHORTS, history, plane, segments
from visualization.foundation import Market

STATUS = {
    "current": "Currently classified",
    "historical_only": "Historical classification only",
    "never_classified": "Never classified",
}


def label(key):
    names = {
        "median_ppsf": "Median price per square foot",
        "fedfunds": "Federal funds rate",
        "price_to_income": "Price-to-income ratio",
        "spread_10y_2y": "10Y–2Y spread",
        "spread_10y_fedfunds": "10Y–federal funds spread",
        "laus_unemployment_rate": "LAUS unemployment rate",
    }
    return escape(names.get(key, key.replace("_", " ").title()))


def number(value, signed=True):
    exact = repr(float(value))
    rounded = format(value, "+.3f" if signed else ".3f")
    return f'<data value="{exact}" title="{exact}"><span>{rounded}</span><span>{exact}</span></data>'


def assessment(m):
    if not m.current:
        last = (
            f"Last assignment in {m.trajectory.iloc[-1].date:%B %Y}."
            if len(m.trajectory)
            else "No assignments through this cutoff."
        )
        return f"<h2>No current regime</h2><p>{last} Evidence was insufficient for a classification in {m.context.cutoff:%B %Y}.</p>"
    s = m.current
    values = "".join(
        f'<div><small>{name}</small><strong>{number(s[key],key!="regime_strength")}</strong></div>'
        for key, name in (
            ("demand_score", "Demand"),
            ("supply_score", "Supply"),
            ("regime_strength", "Regime strength"),
        )
    )

    def direction(key):
        return "above" if s[key] > 0 else "below" if s[key] < 0 else "at"

    leads = []
    for axis, rows in m.dimensions.groupby("axis"):
        magnitude = rows.weighted_contribution.abs()
        if magnitude.max() > 0 and magnitude.eq(magnitude.max()).sum() == 1:
            lead = rows.iloc[magnitude.argmax()]
            leads.append(f"{label(axis)} · {label(lead.dimension)} {number(lead.weighted_contribution)}")
    detail = (
        '<p class="leads">Largest contributions by magnitude &nbsp; '
        + " &nbsp; / &nbsp; ".join(leads)
        + "</p>"
        if leads
        else ""
    )
    return f"""<div class="summary"><div><small>Major regime · {label(s['major_regime'])}</small>
    <h2>{label(s['minor_regime'])}</h2></div>{values}</div>
    <p>Demand is {direction('demand_score')} zero and supply pressure is {direction('supply_score')} zero.
    Strength measures distance from the plane’s center.</p>{detail}"""


def trajectory_chart(m, parts, first_month=None):
    gaps = [
        f"{prev[-1].date:%b %Y} → {nxt[0].date:%b %Y}"
        for prev, nxt in zip(parts, parts[1:])
        if nxt[0].gap_before
    ]
    note = "Gaps between observations: " + ", ".join(gaps) + "." if gaps else ""
    if m.cohort in BREAK_COHORTS:
        note += " ACS geography basis changed in January 2021. Read the two periods separately."
    return history(parts, m.context.cutoff, m.cohort, first_month=first_month) + (
        f"<p>{escape(note)}</p>" if note else ""
    )


def charts(m):
    rows = m.trajectory
    if rows.empty:
        return "<section><h2>Regime history</h2><p>No classified observations to plot.</p></section>"
    end = m.context.cutoff.to_period("M")
    plane_parts = segments(m, 13)
    recent = segments(m, 120)
    first = end - 119
    full_chart = trajectory_chart(m, segments(m)) if rows.iloc[0].date.to_period("M") < first else ""
    table = "".join(
        f"<tr><th>{r.date:%Y-%m}</th><td>{label(r.minor_regime)}</td><td>{number(r.demand_strength_score)}</td><td>{number(r.supply_pressure_score)}</td><td>{number(r.regime_strength,False)}</td></tr>"
        for r in reversed(list(rows.itertuples()))
    )
    marker = (
        '<small class="marker">● Current position</small>'
        if m.current
        else (
            "<small>Historical positions only</small>"
            if plane_parts
            else "<small>No classifications in this window</small>"
        )
    )
    return f"""<div class="charts"><section class="plane"><h2>Regime plane</h2>
    <small>{(end-12).to_timestamp():%b %Y} – {end.to_timestamp():%b %Y} · </small>{marker}
    {plane(plane_parts,m.current)}</section>
    <section><h2>Historical trajectory</h2><small>{first.to_timestamp():%b %Y} – {end.to_timestamp():%b %Y} · 10 years</small>
    <div class="legend"><span style="--key:#10659c">Demand</span><span style="--key:#bc571e">Supply</span></div>
    {trajectory_chart(m,recent,first)}
    <details><summary>Complete history · {len(rows)} classified months · {rows.iloc[0].date:%b %Y} – {rows.iloc[-1].date:%b %Y}</summary>
    {full_chart}<div class="scroll"><table><thead><tr><th>Month</th><th>Phase</th><th>Demand</th><th>Supply</th><th>Strength</th></tr></thead><tbody>{table}</tbody></table></div></details></section></div>"""


def contribution(row, level):
    key = row.dimension if level == "dimension" else row.canonical_metric_key
    value = row.weighted_contribution
    color = "negative" if value < 0 else "positive"
    date = (
        ""
        if level == "dimension"
        else f"<small>{row.metric_date:%b %Y} · {int(row.metric_age_days)} days old</small>"
    )
    if level == "metric" and getattr(row, "evidence_geo_id", None) == "united_states__nation":
        date += "<small>National evidence</small>"
    return f"""<tr class="{level}"><th>{label(key)}{date}</th>
    <td>{number(getattr(row,level+'_score'))}</td>
    <td>{number(getattr(row,level+'_weight'),False)}</td>
    <td>{number(getattr(row,'effective_'+level+'_weight'),False)}</td>
    <td class="{color}">{number(value)}</td></tr>"""


def drivers(m):
    local = m.context.scale == "local"
    method = (
        "Persisted Local contributions use ZIP evidence only."
        if local
        else "Reconciled Macro contributions use governed geography and national evidence."
    )
    content = []
    for axis in ("demand", "supply"):
        rows = m.dimensions[m.dimensions.axis.eq(axis)].sort_values("dimension")
        if rows.empty:
            continue
        groups = []
        for d in rows.itertuples():
            metrics = m.metrics[m.metrics.dimension.eq(d.dimension)].sort_values("canonical_metric_key")
            children = "".join(contribution(r, "metric") for r in metrics.itertuples())
            groups.append(contribution(d, "dimension") + children)
        content.append(
            f"""<details open class="axis"><summary>{axis.title()} · {len(rows)} {'dimension' if len(rows)==1 else 'dimensions'}</summary>
        <div class="scroll"><table><thead><tr><th>Dimension / metric</th><th>Score</th><th>Configured weight</th><th>Effective weight</th><th>Contribution</th></tr></thead>
        <tbody>{''.join(groups)}</tbody></table></div></details>"""
        )
    if not content:
        return "<section><h2>Drivers</h2><p>No axis contributions at this cutoff.</p></section>"
    title = (
        "What is driving this market?" if m.current else "Partial axis evidence · no current classification"
    )
    return f"""<section><h2>{title}</h2><p>{method} Axis definitions and weights differ by model.
    Each contribution applies to its parent. Metric ages are measured at the reporting cutoff.</p>{''.join(content)}</section>"""


def evidence(m):
    ctx = m.context
    items = {
        "Run": ctx.run_id,
        "Manifest SHA-256": ctx.manifest_sha256,
        "Geography": m.geo_id,
        "Experiment": ctx.experiment_id,
        "Reporting cutoff": ctx.cutoff.date(),
    }
    for key in (
        "model_id",
        "pipeline_version",
        "serving_artifact_id",
        "serving_db_sha256",
        "configuration_identity",
        "inventory_id",
        "mapping_sha256",
        "input_binding_id",
        "source_set_id",
    ):
        if ctx.metadata.get(key):
            items[key] = ctx.metadata[key]
    items.update(ctx.metadata["config_hashes"])
    identities = "".join(f"<dt>{escape(k)}</dt><dd>{escape(str(v))}</dd>" for k, v in items.items())
    lines = []
    if m.current:
        lines.append(f"Oldest contributing axis input: {int(m.current['max_axis_age_days'])} days.")
    if m.cohort:
        lines.append(f"Geographic continuity: {label(m.cohort)}.")
        source = m.evidence["source_metrics"]
        observed = source[source.metric_origin.ne("derived")]
        lines.append(f"{len(observed)} source observations through cutoff.")
        mapping = m.evidence["acs_mapping_lineage"]
        if len(mapping):
            latest = mapping.sort_values("date").iloc[-1]
            lines.append(
                f"Latest ACS mapping: ZCTA {escape(str(latest.zcta))} · ACS {latest.acs_vintage} · geography basis {latest.geography_vintage}."
            )
        fresh = m.freshness["freshness_derived"]
        if len(fresh):
            r = fresh.sort_values("date").iloc[-1]
            lines.append(
                f"Latest {label(r.derived_metric_key)} input check ({r.date:%Y-%m-%d}): {label(r.derived_freshness_status)}, governing component age {int(r.governing_component_age_days)} days at that observation."
            )
        lines.append(
            f"Invalid evidence intervals: {len(m.evidence['invalidation_windows'])}. Carry-forward rows excluded: {len(m.evidence['basis_carry_forward_suppression'])}."
        )
    elif not m.current:
        lines.append("No current Macro assignment. Cutoff driver freshness unavailable.")
    else:
        lineage = m.freshness["lineage"]
        lines.append("Persisted driver evidence — " + ", ".join(label(key) for key in lineage)
                     if lineage else "Drivers reconstructed from governed weights and persisted source scores.")
        for key in ("monthly_indicators", "annual_structural_axis_evidence"):
            item = m.freshness[key]
            lines.append(
                f"{label(key)}: {item['metric_count']} metrics · latest score date {escape(item['latest_evidence_date'] or 'unavailable')}."
            )
        unknown = m.freshness["unknown"]["metric_count"]
        if unknown:
            lines.append(f"Unclassified metric cadence: {unknown}.")
    support = ""
    if m.cohort and len(observed):
        latest = observed.sort_values("date").groupby("canonical_metric_key").tail(1)
        entries = "".join(
            f"<li>{label(r.canonical_metric_key)} · {r.date:%Y-%m-%d} · {escape(r.metric_origin)}</li>"
            for r in latest.itertuples()
        )
        support = f"<details><summary>Latest source observation dates</summary><ul>{entries}</ul></details>"
    return f"""<section><h2>Evidence quality</h2><ul>{''.join(f'<li>{line}</li>' for line in lines)}</ul>{support}
    <details><summary>Run, source and configuration identities</summary><dl>{identities}</dl></details></section>"""


COMPLETENESS = {
    "complete": "Complete evidence",
    "partial": "Partial evidence",
    "unknown": "Not assessed",
    "unavailable": "Evidence unavailable",
}


def completeness(m):
    """Coverage of configured axis drivers at cutoff, independent of their age."""
    if not m.current:
        observed = (not m.evidence["source_metrics"].empty if m.context.scale == "local"
                    else m.freshness.get("has_evidence"))
        return "unavailable" if observed is False else "unknown"
    if "unavailable" not in m.freshness or not m.freshness.get("axis_coverage"):
        return "unknown"
    return "partial" if m.freshness["unavailable"] else "complete"


def evidence_header(m):
    state = completeness(m)
    age = f"Oldest contributing input · {int(m.current['max_axis_age_days'])} days" if m.current else (
        "Input age unavailable · No current assignment"
    )
    heading = f"""<div class="reading"><div class="eyebrow">{STATUS[m.availability]}</div>
    <span class="completeness {state}">{COMPLETENESS[state]}</span><small>{age}</small></div>"""
    if state in ("unknown", "unavailable"):
        reason = ("No market evidence through cutoff." if state == "unavailable" else
                  "Current driver completeness cannot be established.")
        return heading + f"<p>{reason}</p>"

    axes = m.freshness["axis_coverage"]
    parts = []
    for axis in ("demand", "supply"):
        item = axes[axis]
        parts.append(f"""<div><b>{axis.title()}</b> · {item['available']} of {item['configured']} dimensions
            <small>Available configured weight · {item['available_weight']:.6g}</small></div>""")
    body = '<div class="axis-coverage">' + "".join(parts) + "</div>"
    gaps = m.freshness["unavailable"]
    if gaps:
        lines = []
        for parent, missing in gaps.items():
            names = ", ".join("Labor demand" if key == "demand" else label(key) for key in missing)
            lines.append(f"<li><strong>Partial {label(parent)} coverage</strong> · Missing {names}</li>")
        body += '<ul class="gaps">' + "".join(lines) + "</ul>"
        body += ("<p>Production renormalizes the configured weights of available inputs "
                 "within each affected axis or dimension.</p>")
    return heading + body + (
        "<p class='scope'>All dimensions can be present even when some metrics are missing. "
        "Completeness covers axis dimensions and their metrics at cutoff. Age is shown separately.</p>"
    )


def briefing(m: Market):
    ctx = m.context
    local = ctx.scale == "local"
    level = "ZIP" if local else ("CBSA metro" if m.geo_id.endswith("__cbsa_metro") else "County")
    return f"""<article><div class="eyebrow">{label(ctx.scale)} · {level} &nbsp; / &nbsp; Reporting month &nbsp; {ctx.cutoff:%B %Y}</div>
    <h1>{escape(m.name)}</h1><section class="overview">{evidence_header(m)}
    {assessment(m)}</section>
    {charts(m)}
    <p class="note">Full-snapshot restated history. These scores use the selected run’s evidence and do not reconstruct information available at each historical date.</p>
    {drivers(m)}{evidence(m)}</article>"""


def preview(markets, *, synthetic):
    """One self-contained document with a small switcher for review cases only."""
    css = Path(__file__).with_name("briefing.css").read_text()
    buttons = []
    pages = []
    for i, m in enumerate(markets):
        name = "Macro · DC" if m.context.scale == "macro" else "ZIP " + escape(m.name.split(",")[0])
        buttons.append(f'<button aria-controls="case{i}" aria-pressed="{str(i==0).lower()}">{name}</button>')
        pages.append(f'<div id="case{i}" {"" if i==0 else "hidden"}>{briefing(m)}</div>')
    warning = (
        "<aside>Synthetic fixtures · For interface review only. These are not actual market conditions.</aside>"
        if synthetic
        else ""
    )
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>{'Synthetic preview · ' if synthetic else ''}Market briefing | Real Estate Intel</title><style>{css}</style></head>
    <body><header><div><b>Real Estate Intel</b><span>Market briefing</span><small>Offline review</small></div></header>{warning}
    <main><div class="toolbar"><nav aria-label="Preview cases">{''.join(buttons)}</nav><label><input type="checkbox"> Full precision</label></div>
    {''.join(pages)}</main>
    <script>const buttons=document.querySelectorAll("button");
    for (const b of buttons) b.onclick=()=>{{for (const tab of buttons){{
    tab.setAttribute("aria-pressed",tab===b);document.getElementById(tab.getAttribute("aria-controls")).hidden=tab!==b;
    }}}};
    document.querySelector("input").onchange=e=>document.body.classList.toggle("exact",e.target.checked);
    </script></body></html>"""
