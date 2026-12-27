"""Inline SVG views of observed assignments. Geometry labels always come from the run."""

import math
from html import escape

import pandas as pd

from regime.local_engine import TRANSITION
from visualization.regime_snapshot import (
    MAJOR_BOUNDARY_DEGREES,
    MICRO_REGIME_OPACITY,
    RADIAL_REFERENCES,
    REGIME_COLORS,
    SECTOR_SPECS,
)

BREAK_COHORTS = {"boundary_discontinuity", "new_2020_basis", "discontinued_after_2010_basis"}


def segments(market, months=None):
    """Slice by calendar month before splitting. Missing months never extend a window."""
    history = market.trajectory
    if months is not None:
        end = market.context.cutoff.to_period("M")
        history = history[history.date.dt.to_period("M").between(end - (months - 1), end)]
    breaks = history.gap_before.copy()
    if market.cohort in BREAK_COHORTS:
        breaks |= history.date.ge(TRANSITION) & history.date.shift().lt(TRANSITION)
    return [list(rows.itertuples()) for _, rows in history.groupby(breaks.cumsum())]


def point(x, y):
    return f"{x:.2f},{y:.2f}"


def dot(x, y, row, color, radius):
    title = escape(
        f"{row.date:%b %Y} · {row.minor_regime.replace('_',' ')} · Demand {row.demand_strength_score:+.3f} · Supply {row.supply_pressure_score:+.3f}"
    )
    return f'<circle cx="{x:.2f}" cy="{y:.2f}" r="{radius}" fill="{color}"><title>{title}</title></circle>'


def plane(parts, current):
    # Fit the displayed Cartesian coordinates, not their radial distance.
    # The circular sector shading is a reference, never a clipping mask.
    peak = max(
        (max(abs(r.supply_pressure_score), abs(r.demand_strength_score)) for part in parts for r in part),
        default=0,
    )
    if current:
        peak = max(peak, abs(current["supply_score"]), abs(current["demand_score"]))
    extent = 0.75 if peak <= 0.75 else math.ceil(peak * 110) / 100
    scale = 118 / extent

    def polar(angle):
        rad = math.radians(angle)
        return point(118 * math.cos(rad), -118 * math.sin(rad))

    svg = [
        '<svg viewBox="-195 -157 390 314" role="img" aria-label="Regime plane. Supply increases right and Demand increases upward.">'
    ]
    for start, end, regime, phase in SECTOR_SPECS:
        svg.append(
            f'<path d="M0,0 L{polar(start)} A118,118 0 0 0 {polar(end)} Z" fill="{REGIME_COLORS[regime]}" opacity="{MICRO_REGIME_OPACITY[phase]*1.7}"/>'
        )
    for angle in MAJOR_BOUNDARY_DEGREES:
        svg.append(f'<path d="M0,0 L{polar(angle)}" stroke="#83949a" stroke-dasharray="3 3"/>')
    for radius in RADIAL_REFERENCES:
        svg.append(f'<circle r="{radius*scale:.2f}" fill="none" stroke="#a2b4ba" stroke-dasharray="2 3"/>')
    svg.append('<path d="M-118 0H118 M0 -118V118" stroke="#96a9b3"/>')
    for sign in (-1, 1):
        tick = sign * 118
        svg.append(f'<path d="M{tick:.2f} -4v8 M-4 {tick:.2f}h8" stroke="#506777"/>')
    for x, y, label in [
        (0, -135, "Expansion"),
        (159, 4, "Hypersupply"),
        (0, 139, "Recession"),
        (-159, 4, "Recovery"),
    ]:
        svg.append(
            f'<text x="{x}" y="{y}" text-anchor="middle" font-size="11" font-weight="600">{label}</text>'
        )
    for part in parts:
        xy = [(r.supply_pressure_score * scale, -r.demand_strength_score * scale) for r in part]
        points = " ".join(point(*p) for p in xy)
        svg.append(f'<polyline points="{points}" fill="none" stroke="#395a76" stroke-width="1.6"/>')
        for r, (x, y) in zip(part, xy):
            svg.append(dot(x, y, r, "#395a76", 2.2))
    key = ""
    if current:
        x = current["supply_score"] * scale
        y = -current["demand_score"] * scale
        # A hollow ring keeps even coincident observations visible at their true centers.
        observations = [row for part in parts for row in part]
        if len(observations) >= 2:
            previous, latest = observations[-2:]
            px = previous.supply_pressure_score * scale
            py = -previous.demand_strength_score * scale
            if (previous.date + pd.offsets.MonthEnd() == latest.date
                    and math.hypot(px - x, py - y) <= 8):
                svg.append(
                    f'<circle class="previous" cx="{px:.2f}" cy="{py:.2f}" r="8" '
                    f'fill="none" stroke="#142e42" stroke-width="1.5"><title>{previous.date:%b %Y}</title></circle>'
                )
                key = f" · ○ Previous month ({previous.date:%b %Y})"
        svg.append(
            f'<circle class="current" cx="{x:.2f}" cy="{y:.2f}" r="5" fill="#ce4528" stroke="white" stroke-width="1.5"/>'
        )
    svg.append("</svg>")
    return "".join(svg) + f"<small>Supply → &nbsp; Demand ↑ &nbsp; · &nbsp; Both axes ±{extent:.2f}{key}</small>"


def history(parts, cutoff, cohort, *, first_month=None):
    if not parts:
        return "<p>No classified observations in this window.</p>"
    start = (first_month if first_month is not None else parts[0][0].date.to_period("M")).ordinal
    end = cutoff.to_period("M").ordinal
    span = max(1, end - start)

    def x(date):
        return 42 + 510 * (date.to_period("M").ordinal - start) / span

    limit = max(
        0.1,
        math.ceil(
            10
            * max(
                max(abs(r.supply_pressure_score), abs(r.demand_strength_score))
                for part in parts
                for r in part
            )
        )
        / 10,
    )
    svg = [
        '<svg viewBox="0 0 590 258" role="img" aria-label="Monthly Demand and Supply scores through the reporting cutoff">'
    ]
    for value in (limit, limit / 2, 0, -limit / 2, -limit):
        y = 108 - 86 * value / limit
        color = "#94a6b2" if value == 0 else "#e1e8eb"
        svg.append(
            f'<path d="M42 {y}H552" stroke="{color}"/><text x="34" y="{y+4}" text-anchor="end">{value:g}</text>'
        )
    if cohort in BREAK_COHORTS and parts[0][0].date < TRANSITION <= cutoff:
        pos = x(TRANSITION)
        svg.append(
            f'<path d="M{pos} 14V220" stroke="#894a27" stroke-dasharray="4 4"><title>ACS geography basis change</title></path>'
        )
    for part in parts:
        for field, color in (("demand_strength_score", "#10659c"), ("supply_pressure_score", "#bc571e")):
            xy = [(x(r.date), 108 - 86 * getattr(r, field) / limit) for r in part]
            coords = " ".join(point(*p) for p in xy)
            svg.append(f'<polyline points="{coords}" fill="none" stroke="{color}" stroke-width="2.5"/>')
            for r, (px, py) in zip(part, xy):
                svg.append(dot(px, py, r, color, 3 if len(part) == 1 else 1.6))
        for r in part:
            width = min(20, 510 / span)
            svg.append(
                f'<rect x="{x(r.date)-width/2:.2f}" y="211" width="{width:.2f}" height="7" fill="{REGIME_COLORS[r.major_regime]}"><title>{r.date:%b %Y} · {escape(r.major_regime)}</title></rect>'
            )
    count = min(5, end - start)
    for i in range(count + 1):
        date = pd.Period(ordinal=start + round(i * span / max(count, 1)), freq="M").to_timestamp()
        svg.append(f'<text x="{x(date):.2f}" y="242" text-anchor="middle">{date:%b %y}</text>')
    legend = "".join(
        f'<span style="--key:{color}">{label.title()}</span>' for label, color in REGIME_COLORS.items()
    )
    return "".join(svg) + f'</svg><div class="legend">{legend}</div>'
