# Shared visualization design contract

L-P3A (architecture assessment) and L-P3B (user-reviewed product design) are accepted. This contract governs subsequent delivery. The [roadmap](../regime_engine_roadmap.md) governs sequencing.

## Product and navigation

One briefing-first, discovery-enabled Macro/Local intelligence product retains artifact-first static publication. Separate adapters interpret independent analytical contracts and feed shared presentation components. Each model retains its own acceptance, execution and publication gates.

A distinct home workspace supports a configurable priority-market watchlist. Provide global geography search, explicit Macro/Local selection and persistent, collapsible geography navigation. Map and searchable catalog share one eligible universe. Keep every eligible market discoverable, including markets without a classification. Require verified geographic relationships for Macro-to-Local navigation. Offer dedicated and contextual comparison entry points. Show market counts across supported geography levels with explicit denominators, separating data coverage from regime classification at the reporting cutoff.

## Market briefing

Lead with the executive assessment, regime plane and historical trajectory. Group drivers by Demand and Supply. Progressively disclose Axis → Dimension → Metric → Feature → Source observation. Distinguish raw Level, Short and Long features from normalized features and composite scores. Show freshness, continuity, availability and provenance. Preserve observation and publication dates where available, model/configuration identities and reporting cutoffs. Show gaps, geography basis changes and restated history explicitly.

## Market context

Keep structural fundamentals separate from cyclical drivers and from supplementary activity and liquidity. Candidate fundamentals include population, household income and GDP. Candidate supplementary indicators include days on market, homes sold and months of supply. Require verified geography-specific observations. Never inherit parent geography values. A metric's level and growth transformations belong to its features, not separate canonical metrics. Structural feature definitions and horizons require separate analytical approval.

## Foundation boundary

The existing Macro site uses five Parquet tables and governed registries in an offline Python/Plotly build. Preserve its numerical resolver, national evidence rules and reconciliation. Local supplies 22 analytical and two reporting artifacts with persisted contributions. Use the complete eligible catalog, exact cutoff status, native ACS geography and effective weights. Through-cutoff stage coverage cannot substitute for current classification. Never carry a historical assignment into an unclassified month. Local history is full-snapshot restated.

From the repository root, construct `visualization.macro.MacroAdapter(run_path, month)` or `visualization.local.LocalAdapter(run_path, month)` with a complete selected immutable run directory and explicit YYYY-MM. Supply `expected_manifest` for an independently pinned digest. The caller selects an accepted run. Internal consistency checks alone do not establish acceptance. Use `market(geo_id, name)` for a governed Macro county or `market(geo_id)` for a Local catalog entry. The shared Market carries current state if available, observed assignment trajectory with gap markers, cutoff contributions, evidence and run context. Local evidence retains continuity segments and source lineage. The caller owns one adapter per build. Legacy manifest-free Macro previews remain outside the verified adapter contract.

## Reserved capabilities

Leave the structural–cyclical 2×2 opportunity discovery matrix, Structural Market Profile engine, Cross-Market Opportunity Intelligence, forecasting, as-published history, point-in-time reconstruction and change detection across accepted cycles for separately governed work. No methodology for these capabilities is approved here.

## L-P3C.1 offline acceptance

Use the reviewed checkout and active Python 3.11 project environment with pytest. Keep credentials unset. The frozen [August Macro archive](../audit/august_2026_macro_production_closeout.md) and expanded runs can live outside the review checkout. The [L-P1 control](local_regime_production_v1.md) retains [24-artifact equivalence](../local_monthly_acceptance.md). Set the three absolute input paths first if they differ from these defaults. Reuse these exports for standalone checks below.

```sh
export MACRO_REPO="${MACRO_REPO:-$HOME/Desktop/GitHub Projects/realestate-intel}"
run=macro_regime_production_202608_corrected_ec64d03c751e1117
if [ -z "${MACRO_ARCHIVE:-}" ] && [ -f "$MACRO_REPO/$run.tar.gz" ]; then
  MACRO_ARCHIVE="$MACRO_REPO/$run.tar.gz"
fi
export MACRO_ARCHIVE="${MACRO_ARCHIVE:-$HOME/Downloads/$run.tar.gz}"
export MACRO_CONTROL="${MACRO_CONTROL:-$MACRO_REPO/artifacts/regime/runs/$run}"
export LOCAL_CONTROL="${LOCAL_CONTROL:-$MACRO_REPO/artifacts/local_regime_production/runs/local_production_august_2026_r3_v1}"
for input in "$MACRO_ARCHIVE" "$MACRO_CONTROL/manifest.json" "$LOCAL_CONTROL/manifest.json"; do
  test -f "$input" || { echo "Missing frozen input $input" >&2; exit 1; }
done
export PYTHONPATH=.
python -m pytest -q tests/test_visualization_foundation.py tests/test_macro_reporting_month.py tests/test_macro_deployment_contract.py tests/test_local_production.py tests/test_local_monthly_offline.py
python scripts/smoke_tests/90_99/107_regime_visualization_mvp.py
python -m scripts.accept_visualization_august --archive "$MACRO_ARCHIVE" --macro "$MACRO_CONTROL" --local "$LOCAL_CONTROL"
python scripts/smoke_tests/100_109/108_macro_regime_static_deployment.py --run "$MACRO_CONTROL" --reporting-month 2026-08
```

Require zero exits. Record commit, input identities, elapsed times and output. The checker pins the Macro archive and embedded manifest and the Local control manifest, checks DC numerical parity, 139 eligible ZIPs, 109 current, 30 without current classification, 13,504 persisted assignments, exact cutoff score and contribution fidelity and unchanged input hashes. Smoke 108 renders twice into temporary directories. A missing package or mismatch blocks real-data acceptance. Never regenerate frozen inputs to satisfy this check.

### L-P3C.1 implementation acceptance

Mac-local acceptance passed on head `7bdc2b3a574c2bd3f066ae4498265e2c68c45e37`, tree `489bb326ff2ff3a626eece4814ac15e7b38b6794`. The supplied acceptance record confirms 68 regression tests and smokes 107 and 108 passed. Macro DC scores, regime and drivers matched exactly. Of 139 eligible Local ZIPs, 109 were classified at the August cutoff and 30 lacked current classification. All 13,504 persisted Local assignments and reviewed contributions matched exactly. Frozen input hashes were unchanged. Real-data Local loading and indexing took 0.756 seconds and resolving all 139 markets took 0.605 seconds. This closes implementation acceptance only. Publication and operational activation remain separately gated.

## L-P3C.2 pre-refinement acceptance baseline

The initial Mac-local automated review passed on head `3602aa2165b618b723a143ce85f4a675344bab2e`, tree `59c2bdade4cf6f48ba243aac38b00e9b80b7c8e5`. The supplied record confirms 69 regression tests, smokes 107 and 108, exact Macro DC August score, regime and driver parity, and exact Local parity across 139 eligible markets, 109 current, 30 without current classification and 13,504 persisted assignments. Frozen input hashes matched before and after preview generation. The tracked working tree was clean.

The August 2026 preview rendered Macro DC, ZIP 20019 and ZIP 20020 as current and ZIP 20027 as never classified. The two manifest SHA-256 identities below pin that baseline. These observations apply to the frozen inputs only. The revised windows are product refinements. Acceptance of the earlier revision does not close final visual review or authorize operations.

## Briefing display windows

- Anchor both views to the explicit reporting month. The plane includes that month and the preceding 12 calendar months. Only the exact current assignment receives a current marker. Display both axes at ±0.75 by default. If any displayed coordinate exceeds that magnitude, expand both axes symmetrically to the largest absolute coordinate plus 10% padding, rounded up to the next hundredth. Show the actual extent and use equal SVG units per score on both axes. Keep diagonal observations visible beyond the circular shading. The analytical domain remains ±1 per axis. Future multi-market comparisons must use one common extent computed across all displayed coordinates in the comparison.
- Default the timeline to 120 calendar months including the cutoff. August 2026 therefore shows September 2016 through August 2026. Preserve blank periods, observation dates, gaps, applicable geographic breaks and full-snapshot restatement disclosure. Expand **Complete history** for all available observations through cutoff and the longer plot when applicable.

## Deferred product requirements

- **L-P3C.3** implements the approved navigation and discovery architecture above, including verified Macro–Local geographic relationships.
- **L-P3C.4** investigates signed contribution views from axis to dimension to metric to feature. Make metric-level feature drilldowns expandable and collapsed by default. Distinguish scores, configured weights, effective weights and weighted contributions at each applicable level. Retain detailed numerical tables as secondary audit views. Consume persisted contribution lineage where available. Never score independently in the presentation layer.
- **Future forecasting visualization** should pair the next 12 months of projected coordinates with the recent plane and historical trajectory. Visually separate projections from historical evidence in both views. This is deferred until separately approved forecasting work.

## L-P3C.2 offline briefing review

From a clean checkout with the project environment active and the same frozen files as above, run the following commands. The acceptance checker verifies the release and control identities. Neither command runs scoring or publishes a site.

```sh
export PYTHONPATH=.
python -m scripts.accept_visualization_august --archive "$MACRO_ARCHIVE" --macro "$MACRO_CONTROL" --local "$LOCAL_CONTROL"
review_dir="$(mktemp -d)"
python -m scripts.build_market_briefing \
  --macro "$MACRO_CONTROL" \
  --local "$LOCAL_CONTROL" \
  --macro-manifest aab566629e89609da5d2df38b6c6e4512affaee67211be9b78bea6513da64ffc \
  --local-manifest d5205c45f5a891840218b43d79454e8db1b59157e151c15a692a23d0636f55d6 \
  --month 2026-08 --output "$review_dir/briefing.html"
open "$review_dir/briefing.html"
```

The single HTML file embeds CSS, SVG and a small script. The review buttons switch only among DC, eligible 20019 and 20020, and one additional ZIP per availability state still missing from that selection, if present. No current marker or headline score appears for an unclassified market. Check the historical table, gaps, ACS basis breaks and exact cutoff. Turn on **Full precision** to compare scores, weights and contributions against the accepted evidence. Confirm the printed manifest identities and the source/configuration disclosure. Review both wide and narrow screens. Report missing states rather than substituting fixture evidence into a real review.

For deterministic fixture review without frozen runs, use a fresh temporary directory. Fixture geography labels are real identifiers with synthetic observations and availability. Fixture manifests can have different creation timestamps across test sessions. Rebuilding from the same inputs must produce identical HTML.

```sh
cases="$(mktemp -d)"
python -m pytest -q tests/test_market_briefing.py --basetemp="$cases/tests"
open "$cases/tests/test_offline_preview0/briefing.html"
```

Use `--synthetic` for other synthetic runs. The renderer also recognizes the test manifests' synthetic flag. The existing Macro deployment command and published site are unchanged.

## L-P3C.2 final acceptance

**PASS.** The final Mac-local acceptance record supplied by the reviewer covers head `b5bebebbedb704dce6203e3add565968498f56ee`, tree `0fdd401e1eb0e034ad475f6e62968a20a8c116d0`. [PR #336](https://github.com/chineduezebuiroh/realestate-intel/pull/336) merged as `3076366c0f7b39755a98a51708781e10d789621f`. Git verification confirmed the merge has the identical tree and no file differences from the accepted head.

All 76 regression tests passed in 16.39 seconds. Smokes 107 and 108 passed. Macro and Local numerical parity was exact. Of 139 eligible Local markets, 109 were classified at the August cutoff and 30 lacked current classification. All 13,504 persisted assignments matched. Frozen input integrity and clean tracked working tree checks passed. The reviewer approved the final real-data visuals. This closes C.2 offline acceptance. C.3 review, publication and operational activation remain separate.

## L-P3C.3 offline navigation review

The supplied Mac review of head `1adf2e4949cc8617669f9a7777cfa9de953d6932`, tree `3e14a7cdff06c649aae38491c30b1f6fdd0f776a`, passed 84 tests with one optional Playwright skip, smokes 107 and 108, exact DC and Local parity and frozen integrity checks. Workspace generation then failed on 120 governed ZIPs shared by Macro metric evidence and Local eligibility. This was an inventory scope error. C.3 remained open at that revision.

The supplied Mac review of `746d5fe670d7b54abb98a256c0ccab5a827721a9`, tree `02348a6163726c25906092b00f5d7f4fd9c8bdef`, passed 86 tests with one optional Playwright skip, smokes 107/108, DC and Local parity and input integrity. Inventory passed. The subsequent Macro diagnostic resolved 162 counties and 37 metros. It rejected 27 metros with partial dimensions and Franklin City County VA with a Supply reconciliation error. This failure required a new Mac gate.

### v0.2 workspace review

**L-P3C.3 and product v0.2 accepted offline.** The founder confirmed the corrected Demand and Supply driver column alignment and approved the integrated Macro/Local workspace on frozen August 2026 data.

| Accepted implementation | Git identity |
| --- | --- |
| Head | `9e388641eeea3a86543565b63ec74852a419e175` |
| Tree | `88afe8e08adc501d0500236b9cc6e2c518474ee8` |

The supplied final Mac automated gate passed on this implementation. The documentation closeout is a separate revision.

- 109 tests passed with one optional Playwright skip. Smokes 107 and 108 passed.
- All 227 Macro markets resolved without reconciliation failures. Local parity was exact across 13,504 persisted assignments. The workspace exposed 366 markets, including all 139 eligible ZIPs.
- The two deterministic builds took 24.09 and 24.15 seconds. The workspace was 91 MB. Frozen inputs remained unchanged.

This decision closes offline workspace acceptance only. C.4, L-P3D, L-P4 and operational approvals remain separate.

#### Earlier review and repeat checks

The supplied Mac automated log ends in PASS for head `6a02160b46f970f627820d3e476d32948a3eb5a4`, tree `81fd6d3497d825ff9bd8d6213142a0303fb4b169`. It records 109 passes in 24.65 seconds and one optional Playwright skip, smokes 107/108, exact DC and Local parity, 227/227 Macro resolutions, unchanged inputs, matching repeat builds and a clean tracked tree. The two builds took 25.18 and 24.64 seconds and produced a 91M workspace. County completeness was 162 complete and one partial, metro completeness 37 complete and 27 partial. ZIPs had 96 complete, 13 partial and 30 unassessed. The founder separately reviewed the real workspace favorably.

For repeat visual checks, expand Demand and Supply for DC and ZIP 20019. Check aligned names, scores, configured weights, effective weights and contributions at both precision settings. Long names wrap while wide numeric tables scroll within the axis on narrow screens. Verify disclosures, expansion and page width on mobile. See [product milestones and refresh dependencies](../regime_engine_roadmap.md#product-milestones-and-refresh-dependencies) for v0.1 through proposed v0.4.

### Frozen Macro resolver acceptance

**PASS** on head `19ea4fce99eb6f4f16e8eec7ac4cc7461f7ca678`, tree `7be1ad4905e882a79aea2974b910cf590d10bc60`. The supplied August 2026 Mac diagnostic resolved all 227 Macro markets, including 163 counties and 64 CBSAs. All had current classifications. There were zero reconciliation failures. Persisted alignment and contribution lineage were verified and frozen input hashes were unchanged. Franklin City County VA's only contributing Supply dimension metric was active inventory, with configured weight 0.65 and effective weight 1.0.

The diagnostic reported driver gaps for 28 currently classified markets, including 1 of 163 counties and 27 of 64 CBSAs. The [roadmap](../regime_engine_roadmap.md#l-p3-shared-visualization-and-acceptance) defers investigation of the concentration to future engine validation and source coverage work. Acceptance here covers the Macro resolver on the identified revision. The subsequent workspace decision is recorded above.

### Driver completeness in the workspace

Classification uses the exact reporting month. Evidence availability counts observations through cutoff. The briefing separately displays the age in days of the oldest contributing axis input. No age threshold or confidence rating is assigned. Home groups counts by model and geography level. Explore, the watchlist, comparison and the briefing use the same four states.

| State | Meaning |
| --- | --- |
| Complete evidence | All configured axis dimensions and their active metrics are present at cutoff. This makes no claim about individual features or source freshness. |
| Partial evidence | A valid current classification lacks one or more configured dimensions or metrics. Even an axis with every dimension present can lack a metric. |
| Not assessed | Evidence exists without a current assignment, or the current driver scope cannot be established. |
| Evidence unavailable | No market evidence was recorded through cutoff and there is no current assignment. |

Each axis shows its available and configured dimension counts and the sum of the available dimensions' configured weights. The header lists gaps and explains renormalization within each affected parent. Macro uses the accepted resolver's coverage and governed membership. Local checks persisted cutoff contributions against the independently verified Local production membership and weights. Local market context is outside the axes. A mismatch still fails validation. No missing driver receives a synthetic zero. Classification filters are independent of the evidence filter.

### Navigation and discovery

Match the checkout to the [accepted implementation](#v02-workspace-review) before running the gate below.

The current marker has radius 5 SVG units and a contrasting white outline. When the preceding calendar month lies within 8 SVG units, a labeled hollow ring marks its true center, even for coincident observations. Gaps do not receive a previous-month ring. Coordinates, axes and cutoff rules remain unchanged.

Home shows counts and a configurable watchlist. Explore filters the same catalog by name or stable slug, model, level, classification, driver completeness and watchlist. Open a market to read its C.2 briefing. The geography drawer links each market exactly once. ZIPs appear under a verified county or in the unlinked ZIP group. All remain searchable. Browser storage holds only watched slugs, initially empty. File-origin persistence depends on browser policy. If storage fails the list remains usable in memory.

Use `#home`, `#explore`, `#<geo_slug>`, `#compare` and `#compare/<geo_slug>` for direct navigation. Compare pins the selected market first even when unwatched, then lists other watched markets present in the run. Each card separates through-cutoff evidence from classification and displays model, level and cutoff. No scores or rankings enter comparison. Empty lists prompt discovery. Stale identifiers do not create cards. Check Back and Forward, search and filter retention, toggles across views and storage denial at desktop and mobile widths.

- Local uses all eligible entries, including those without source rows. Evidence counts any through-cutoff source metric row, including derived rows. Macro counts geography-specific metric scores through cutoff. National support does not create a market. Neither measure implies freshness or current classification.
- Macro has no eligibility table. Validate every through-cutoff identifier against the governed manifest, including evidence outside presentation scope. Reject missing, unknown, duplicate manifest, ambiguous within-level Redfin or Census identities and unsupported levels. Only counties and CBSA metros may appear in assignments, coordinates, axis scores or dimension scores. Metric scores may also contain ZIP, state and national evidence. Home reports unique counts of those three levels outside Macro presentation. Their rows remain in the adapter for existing evidence rules.
- Union county and CBSA IDs across all five tables before checking for conflicts with Local presentation IDs. Retain historical-only and metric-only markets. Count current assignments at the exact cutoff. No Macro evidence fills Local gaps. The builder prints sorted represented IDs per level. The DC-only deployment stays independent.
- The Mac diagnostic found 163 counties and 64 metros in each analytical table. The 353 metric IDs include those 227 plus 120 ZIPs, 5 states and 1 nation. All 120 ZIPs overlap the 139 eligible Local ZIPs. The remaining 19 remain discoverable. Expect 366 unique markets. The independent gate reads the five Parquet tables, Local eligibility and assignments, the manifest and the generated catalog. It verifies these sets and prints actual current counts, including by Macro level.
- Join included ZIPs in `config/geo_scope_local.csv` to `config/geo_manifest.generated.csv` by Redfin ID and exact name. Resolve explicit `parent_county_table_id` to a unique included county in the build. These are Redfin context links, without any claim of polygon containment. Ambiguous or missing keys yield no link. No verified county-to-metro edges or geographic shapes or points accompany these inputs. Regime geometry and ACS mappings cannot supply a discovery map. Use the catalog pending verified geometry and vintage policy.

### Macro driver reconciliation

The accepted pipeline writes native scores, aligned scores, dimensions, axes and contribution lineage in [pipeline_runner.py](../../regime/pipeline_runner.py). The presenter reads the five core tables and projects the selected month from `aligned_metric_scores`, `metric_contributions` and `dimension_contributions` when recorded. The verified adapter checks the manifest and artifact hashes first. A declared file or contributing row that is missing or inconsistent blocks resolution. The five-table path remains available for runs without those extra artifacts.

- [Production alignment](../../regime/_04_asof_aligner.py) broadcasts only the six national series in `CAPITAL_MARKET_METRICS` to Macro markets. Permits and permit intensity require the selected geography. For each key, use the last native date at or before month-end, then drop an absent score. Age is the difference in days. Older observations can contribute. There is no additional age cutoff. The presentation rejects source ties and checks aligned membership, scores, dates and ages against this selection. A missing metric is omitted from the weighted sum.
- [Dimension aggregation](../../regime/_05_dimension_scorer.py) uses enabled, non-diagnostic Macro memberships. [Axis aggregation](../../regime/_06_axis_engine.py) joins available scored dimensions to enabled axis memberships. Each parent divides configured child weights by their available positive sum. Check child counts, weight sums, maximum ages and parent scores. Dimension omissions require supporting persisted axis coverage and absence of contributing metric evidence. No new threshold applies. The shared briefing and static county views distinguish configured from effective weights, list unavailable inputs and preserve the assignment.
- [Production lineage](../../regime/contribution_lineage.py) supplies configured and effective weights, scores and weighted contributions. Verify parent and child identities and arithmetic before displaying these persisted values. Without persisted lineage the same registry arithmetic reconciles the persisted parent. The existing metric reconciliation tolerance remains in place. Production coverage and contribution comparisons use absolute tolerance 1e-12. Assignment and coordinate values must agree exactly.
- The supplied Anaheim example has three Demand dimensions totaling 0.925 without affordability. Big Stone Gap has three totaling 0.35 without labor demand. Franklin's recorded Supply diagnostics are one metric, weight 0.65, age zero and rounded score 0.496667. The Mac diagnostic confirmed active inventory as the sole contributor. Never select a metric from its weight alone.

### Standalone August Macro diagnostic

From the repository root with the Python 3.11 project environment active and the expanded immutable run present, run the following read-only check. It requires no Local inputs. It validates the pinned Macro manifest and reports every market failure after run verification, including raw Franklin candidates and any persisted aligned and contributing rows. A failed global integrity or schema check blocks the audit. Require 227 attempted, 227 resolved, zero failures, unchanged hashes and exit status zero. Keep the output for review.

```sh
PYTHONPATH=. python -m scripts.check_macro_universe --macro "$MACRO_CONTROL"
```

### Generate a synthetic preview

Use the project environment with pytest. Optional browser tests require Playwright Python and Chromium on PATH. They serve the generated bytes via request interception with networking disabled.

```sh
export PYTHONPATH=.
cases="$(mktemp -d)"
python -m pytest -q -rs tests/test_discovery.py --basetemp="$cases/tests"
open "$cases/tests/test_workspace0/workspace.html"
```

The browser fixture has DC and 139 ZIPs. The separate mixed-scope test mirrors the August ID counts using synthetic history and a single current Macro assignment. Check partial DC, complete 20019, partial 20001, historical-only 20020 and never-classified 20002. All fixture conditions are synthetic. Verify that 20019 links back to DC and ZIPs outside DC have no inferred link to it. Check search by slug, filter reset, saved markets after reload, full precision and complete history on desktop and mobile.

### Frozen Mac gate

Activate `realestate-macro` and run in Bash from the clean PR #337 gate checkout. For reproduction, export `LP3C3_SHA` and `LP3C3_TREE` using the [accepted implementation identities](#v02-workspace-review). Keep credentials unset. Use existing absolute paths via `MACRO_ARCHIVE`, `MACRO_CONTROL` and `LOCAL_CONTROL` if different. The prior log omits their assignments, so the archive defaults to the external production checkout if present, then Downloads. The runs default to that checkout’s artifact directories. Never copy inputs into the gate or regenerate them for acceptance.

```sh
set -euo pipefail
export PYTHONPATH=.
test "$(git rev-parse HEAD)" = "${LP3C3_SHA:?set reviewed head}"
test "$(git rev-parse 'HEAD^{tree}')" = "${LP3C3_TREE:?set reviewed tree}"
export MACRO_REPO="${MACRO_REPO:-$HOME/Desktop/GitHub Projects/realestate-intel}"
run=macro_regime_production_202608_corrected_ec64d03c751e1117
if [ -z "${MACRO_ARCHIVE:-}" ] && [ -f "$MACRO_REPO/$run.tar.gz" ]; then
  MACRO_ARCHIVE="$MACRO_REPO/$run.tar.gz"
fi
export MACRO_ARCHIVE="${MACRO_ARCHIVE:-$HOME/Downloads/$run.tar.gz}"
export MACRO_CONTROL="${MACRO_CONTROL:-$MACRO_REPO/artifacts/regime/runs/$run}"
export LOCAL_CONTROL="${LOCAL_CONTROL:-$MACRO_REPO/artifacts/local_regime_production/runs/local_production_august_2026_r3_v1}"
for input in "$MACRO_ARCHIVE" "$MACRO_CONTROL/manifest.json" "$LOCAL_CONTROL/manifest.json"; do
  test -f "$input" || { echo "Missing frozen input $input" >&2; exit 1; }
done
git show -s --format='%H %T' HEAD
git diff --exit-code HEAD
review_dir="$(mktemp -d "$HOME/Downloads/LP3C3-final.XXXXXX")"
echo "$review_dir"
find "$MACRO_ARCHIVE" "$MACRO_CONTROL" "$LOCAL_CONTROL" -type f -exec shasum -a 256 {} + | LC_ALL=C sort > "$review_dir/before"
python -m pytest -q -rs tests/test_visualization_foundation.py tests/test_macro_reporting_month.py tests/test_macro_deployment_contract.py tests/test_local_production.py tests/test_local_monthly_offline.py tests/test_market_briefing.py tests/test_discovery.py tests/test_macro_evidence.py
python scripts/smoke_tests/90_99/107_regime_visualization_mvp.py
python -m scripts.accept_visualization_august --archive "$MACRO_ARCHIVE" --macro "$MACRO_CONTROL" --local "$LOCAL_CONTROL"
python scripts/smoke_tests/100_109/108_macro_regime_static_deployment.py --run "$MACRO_CONTROL" --reporting-month 2026-08
python -m scripts.check_macro_universe --macro "$MACRO_CONTROL" > "$review_dir/macro-audit.log" 2>&1 || {
  cat "$review_dir/macro-audit.log"
  exit 1
}
cat "$review_dir/macro-audit.log"
for copy in workspace repeat; do
  /usr/bin/time -p python -m scripts.build_market_briefing --workspace --month 2026-08 \
    --macro "$MACRO_CONTROL" --local "$LOCAL_CONTROL" \
    --macro-manifest aab566629e89609da5d2df38b6c6e4512affaee67211be9b78bea6513da64ffc \
    --local-manifest d5205c45f5a891840218b43d79454e8db1b59157e151c15a692a23d0636f55d6 \
    --output "$review_dir/$copy.html" > "$review_dir/$copy.log"
done
cmp "$review_dir/workspace.html" "$review_dir/repeat.html"
# The final CLI line is the destination path, which differs between builds.
sed '$d' "$review_dir/workspace.log" > "$review_dir/workspace.inventory"
sed '$d' "$review_dir/repeat.log" > "$review_dir/repeat.inventory"
cmp "$review_dir/workspace.inventory" "$review_dir/repeat.inventory"
python -m scripts.check_workspace_inventory "$MACRO_CONTROL" "$LOCAL_CONTROL" "$review_dir/workspace.html"
find "$MACRO_ARCHIVE" "$MACRO_CONTROL" "$LOCAL_CONTROL" -type f -exec shasum -a 256 {} + | LC_ALL=C sort > "$review_dir/after"
cmp "$review_dir/before" "$review_dir/after"
git diff --exit-code HEAD
du -h "$review_dir/workspace.html"
open "$review_dir/workspace.html"
```

Repeat the [v0.2 driver alignment checks](#v02-workspace-review). Record head, tree, build time, file size, load responsiveness, model counts and any browser skips. Confirm 139 Local ZIPs, 109 current, 30 without current classification and parity across 13,504 assignments. Inspect DC, Anaheim, Big Stone Gap, Franklin City County VA, 20019, 20020 and 20027 using real statuses. Verify 227 current Macro classifications and 28 partial indicators, including Franklin and 27 CBSAs. The frozen checker compares these observations only in acceptance mode. Verify that the partial filter, watchlist, comparison and briefing labels match and that ZIP counts use Local configuration. Check effective weights and the Franklin audit before accepting. Check parent links, cutoff, manifest IDs and numerical fidelity. Record absent states. No publication or activation is authorized.
