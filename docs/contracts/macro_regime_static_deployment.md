# Macro Regime static deployment contract

## Status and architecture

This contract begins visualization **Phase 2**: deterministic static build,
governed artifact handoff, and GitHub Pages publication. The renderer remains an
analytically read-only consumer of an explicit immutable production run. The
pipeline never discovers `latest`, refreshes data, reruns the regime engine, or
uses DuckDB/Python in the published browser experience.

Generated deployment files live in `site/`, separate from both immutable input
runs and ignored analytical products. `site/` is a transient GitHub Actions
artifact and is not committed. GitHub Pages is preferred because its official
artifact deployment supports repository-path URLs without a generated-content
branch.

## Deterministic build

The authoritative Washington, DC command is:

```bash
PYTHONPATH=. python -u scripts/build_macro_regime_site.py \
  --run artifacts/regime/runs/capital_markets_f4_production_20260818 \
  --output site
```

The run is mandatory and explicit. The builder fails if it is absent or if the
destination is inside the run, clears the destination to prevent stale county
publication, and publishes only `district_of_columbia_dc__county`. It does not
alter evaluation date, geography, run identity, visualization version, schema,
registry hashes, scores, regimes, or narrative semantics.

Output is:

```text
site/
  index.html
  manifest.json
  counties/
    district_of_columbia_dc__county.html
    district_of_columbia_dc__county_snapshot.json
```

The landing page lists available markets with regime, Demand, Supply, and as-of
date. Its Washington, DC link is
`counties/district_of_columbia_dc__county.html`; that direct URL is refresh-safe.
The county page links back with `../index.html`. These relative paths work at a
GitHub Pages project URL such as `https://<owner>.github.io/realestate-intel/`
and preserve the county-first architecture for later explicit expansion.

## Governed artifact handoff and deployment

Production runs are intentionally ignored and absent from clean checkouts. The
workflow therefore **fails closed** until maintainers create a governed GitHub
Release publish bundle from the authoritative immutable run. It never uses a
fixture, substitutes another run, or creates production evidence.

The release asset is a gzip tar archive with exactly one top-level directory,
named for the requested run, containing its manifest and all persisted artifacts.
Create the archive from the directory containing the run, with the asset outside
that directory's run subtree:

```bash
COPYFILE_DISABLE=1 tar -czf "$ASSET" -C "$RUN_ROOT" "$RUN_ID"
sha256sum "$ASSET"
```

On macOS, `COPYFILE_DISABLE=1` prevents tar from adding AppleDouble metadata
entries such as `._<run_id>` outside the expected top-level run directory. The
archive validator rejects those entries; disabling metadata copying preserves
the single-run layout on both macOS and Linux.

The manual dispatch requires `run_id`, `reporting_month` (YYYY-MM), `release_tag`,
`release_asset` (a `.tar.gz` filename), and lowercase `release_sha256`. Inputs
are validated before download; the downloaded digest is checked before extraction.
The workflow requires a complete matching run manifest, verifies all recorded
artifact hashes with `RegimeArtifactStore.verify_run`, and requires the renderer's
input artifacts to be recorded. Both the builder and deployment smoke receive the
requested month. Before uploading, the actual generated manifest and snapshot
must agree with the requested run and month, including the trajectory cutoff and
snapshot hash. The release is the immutable handoff; the Pages artifact is a
derived delivery package.

The legacy monthly refresh orchestrator constructs a normalized tar bundle and a
four-field publication record, and can create a release and dispatch the workflow.
It does not supply `reporting_month`, so its publication dispatch is incompatible
with this five-input contract until separately updated. Do not invoke it for the
corrected run. This workflow does not itself create or change releases.

Required GitHub configuration is: Pages **Source = GitHub Actions**, Actions
enabled, read access to the governed release, and deployment approval/protection
on the `github-pages` environment if the repository requires it. The workflow's
least-privilege permissions grant read-only contents plus Pages and OIDC deploy
rights. Publication is manual by design; run it with **Actions → Deploy Macro
Regime site → Run workflow** after the governed release and all five dispatch values are reviewed.

## Manifest and browser packaging

`manifest.json` exposes snapshot schema and visualization versions, production
run ID, explicit reporting month (or null for legacy builds), generated county identity/name, registry filenames and SHA-256 identities,
and the path, size, and SHA-256 for every published content file. The county
snapshot additionally exposes geography, evaluation date, current persisted
state, cadence freshness, and provenance identities. Checkout-local absolute
paths are deliberately excluded while immutable IDs and hashes are preserved.

Plotly remains embedded in each county HTML file, so interaction does not depend
on a CDN and works under GitHub Pages HTTPS. Published files require no Python,
DuckDB, API, server state, or checkout location. JavaScript-capable browsers—not
mail or mobile attachment previewers—are the supported delivery surface.

## Smoke and acceptance

Deployment Smoke 108 accepts an explicit run and optional `--reporting-month` and builds twice into fresh
temporary directories. It verifies the index, county HTML, snapshot, exact
determinism, manifest identities/hashes/sizes, county-only inventory, production
identity, schema/version, Plotly inclusion, relative index/county navigation,
and absence of `file://` and common absolute filesystem roots. It is separate
from visualization Smoke 107 and runs before every Pages upload:

```bash
PYTHONPATH=. python -u scripts/smoke_tests/100_109/108_macro_regime_static_deployment.py \
  --run artifacts/regime/runs/capital_markets_f4_production_20260818
```

After deployment, acceptance uses the Pages root and direct county URL.

### Desktop

* root and direct county pages load with no broken links;
* Plotly renders, responds to hover, and remains interactive;
* sticky navigation and back-to-index navigation work;
* native evidence/audit disclosures open and close;
* refresh preserves both routes.

### Mobile Safari and Chrome

* root and direct county pages load and refresh;
* responsive Plotly charts render without page-level horizontal overflow;
* sticky navigation can be horizontally scrolled and used;
* disclosure controls remain usable and county navigation works.

The landing table has its own narrow-screen scroll container; it does not widen
the page. Attachment preview support is explicitly not acceptance criteria.

## Local preview

Build first, then serve the output over HTTP:

```bash
cd site
python -m http.server 8000 --bind 0.0.0.0
```

Open `http://localhost:8000/` or the direct county path in a normal browser.
Mobile attachment viewers may block JavaScript and are not supported.

## Failure modes and future extension

Missing authoritative artifacts are an infrastructure boundary, not permission
to fabricate a site. A checksum mismatch indicates an unreviewed or corrupted
handoff. Missing parquet inputs, contradictory registry membership, non-county
geography, or provenance reconciliation errors fail in the existing renderer.
Pages environment rejection and absent release permissions fail before deploy.

Future refresh orchestration can publish a new immutable release asset, select
the explicit run, month, release asset, and digest under review, and invoke the same build. Future county
expansion should replace the builder's one-county publication list with an
explicit governed county manifest. CBSA, mutable databases, APIs, authentication,
forecasting, and static chart fallbacks remain out of scope.
