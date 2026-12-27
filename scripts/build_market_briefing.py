"""Local-only preview. Never replace existing files or write into a selected run."""

import argparse
from pathlib import Path

from scripts.build_macro_regime_site import DC_GEO_ID
from visualization.briefing import preview
from visualization.macro import MacroAdapter
from visualization.local import LocalAdapter


def build(macro, local, month, output, *, workspace=False, synthetic=False, macro_manifest=None, local_manifest=None):
    if any(output.resolve().is_relative_to(run.resolve()) for run in (macro, local)):
        raise ValueError("Output overlaps immutable run")
    county = MacroAdapter(macro, month, expected_manifest=macro_manifest)
    zips = LocalAdapter(local, month, expected_manifest=local_manifest)
    if workspace:
        from visualization.discovery import render_workspace

        html, selected = render_workspace(county, zips, synthetic=synthetic)
    else:
        selected = [county.market(DC_GEO_ID, "Washington DC")]
        preferred = ("20019", "20020")
        for geo_id in sorted(zips.catalog.index):
            if geo_id.split("_")[0] in preferred:
                selected.append(zips.market(geo_id))
        for state in ("current", "historical_only", "never_classified"):
            if any(m.availability == state for m in selected[1:]):
                continue
            candidates = zips.catalog.index[zips.catalog.availability.eq(state)]
            if len(candidates):
                selected.append(zips.market(sorted(candidates)[0]))
        fixture = any(m.context.metadata.get("synthetic_fixture") for m in selected)
        html = preview(selected, synthetic=synthetic or fixture)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(html)
    return selected


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("macro", "local", "output"):
        cli.add_argument("--" + key, required=True, type=Path)
    cli.add_argument("--month", required=True)
    cli.add_argument("--macro-manifest", help="Expected Macro manifest SHA-256")
    cli.add_argument("--local-manifest", help="Expected Local manifest SHA-256")
    cli.add_argument("--synthetic", action="store_true", help="Mark all pages as synthetic fixtures")
    cli.add_argument("--workspace", action="store_true", help="Build all markets and discovery views")
    args = cli.parse_args()
    markets = build(**vars(args))
    if args.workspace:
        for level in ("county", "cbsa_metro"):
            ids = sorted(m.geo_id for m in markets if m.context.scale == "macro"
                         and m.geo_id.endswith("__" + level))
            print("Macro represented markets", args.month, level, len(ids), *ids, sep="\t")
    for market in markets:
        print(market.name, market.availability, market.context.manifest_sha256)
    print(args.output.resolve())


if __name__ == "__main__":
    main()
