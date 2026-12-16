# Experimental Local ACS5 ZCTA supplement

This contract prepares an experimental input for Local review. The accepted August R3 database, production catalogs, ACS1/BPS eligibility, L-B0 configuration, and all production artifacts remain unchanged. The existing Redfin ZIP identities and the full Local universe remain authoritative for Local observations. Census ZCTA observations are stored as distinct `zcta_NNNNN__2010` or `zcta_NNNNN__2020` identities. A same-code relationship is an explicitly disclosed experimental proxy, not geographic equivalence. Income is nominal for the ACS estimate vintage; observation date December 31 is a time-series convention, not a publication date.

## Scope and geographic acceptance

The reviewed L-ACS.2A.5 archive is required by SHA-256 and internal inventory. Candidate acquisition is limited to Census ACS5 B01003_001E and B19013_001E, 2011–2024, where the reviewed inventory establishes a same-code ZCTA candidate. The user-reported evidence is 104/139 identities in 2011–2020 and 109/139 in 2021–2024, with 103 across all 14 years and all 13 core ZIPs across those years. These counts must be independently verified from the local archive; they are not encoded as data. 2009–2010 are out of scope.

The basis is 2010 ZCTAs for ACS 2011–2020 and 2020 ZCTAs for 2021–2024. Summary level 860 is whole ZCTA; 2011–2019 API requests carry a state qualifier as request provenance. A returned state code is validated, and multiple requests for the same native observation must agree exactly. A missing/contradictory value or different estimate cannot be averaged, summed or silently deduplicated. API reference dates do not define geography basis.

A reviewer should approve same-code candidates only after reviewing the 2010–2020 relationship and 2020 county relationship output. A proposed reproducible exception policy is: flag any split or merge, missing same-code intersection, missing relationship evidence, or multi-state 2020 ZCTA; record both fractions of land retained and the involved identities. Report all material boundary changes and obtain an explicit reviewer decision rather than imposing an unapproved automatic cutoff. Land overlap is not population equivalence. Cross-state flags apply only to the 2020 county file, not 2010; historical state-part ambiguities require independent review. Exact Redfin polygons are not required if the reviewer accepts and records their absence and the proxy limitation. ZIPs with no approved mapping remain in the Redfin-only universe.

Official sources: [whole versus state-part summary levels](https://www2.census.gov/api-documentation/using-data-census-gov-differences-in-zcta_zip-code-summary-levels.pdf), [2019 ACS geography](https://api.census.gov/data/2019/acs/acs5/geography.html), [geographic variants](https://www.census.gov/programs-surveys/geography/guidance/geo-variants.html), [2021 ACS geography](https://www.census.gov/programs-surveys/acs/geography-acs/geography-boundaries-by-year.2021.html), and the [2010–2020 ZCTA](https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta510_zcta520_natl.txt) and [2020 ZCTA–county](https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta520_county20_natl.txt) relationship files.

## Single bounded local evidence operation

The independently reviewed archive exists only on the Mac. With the repository environment active, run once from its root. The operation downloads only the two specified official relationship text files into a new directory; it does not call the ACS API or acquire historical estimates. It verifies the evidence archive and every internal file hash, checks the 139-market manifest, builds same-code candidate requests, hashes both relationship files, and reports land overlap and all 2020 state intersections. Output is a new review artifact and is not an approval.

```sh
PYTHONPATH=. python scripts/prepare_local_acs5_acceptance.py \
  --evidence artifacts/lacs2a/evidence-final-2a5.zip \
  --download-directory artifacts/lacs2b/relationship-files \
  --output artifacts/lacs2b/acceptance-candidate.json
```

Default pipe-delimited Census fields are `GEOID_ZCTA5_10`, `GEOID_ZCTA5_20`, `AREALAND_PART`, `AREALAND_ZCTA5_10`, `AREALAND_ZCTA5_20`, and `GEOID_COUNTY_20`. If a provider schema differs, the command fails closed; inspect official headers and use the explicit column-name options shown by `--help`. Existing local files can instead be supplied with `--change-file` and `--county-file`. Review `missing_relationship_zctas`, `cross_state_2020`, splits/merges, land fractions and acquisition request identities. Counts and exception findings are pending that live local operation.

## Experimental contracts and remaining gate

`sources.census_acs.local_zcta` constructs vintage-bound native identities and a targeted ACS5-only plan using the existing ACS request planner. It verifies response identity and classifies existing Census missing-value sentinels; it can build physical artifacts with the existing source artifact writer, including native geographic vintage, ACS vintage, request states, original variable, nominal income dollar year and bound mapping/evidence digests. `acquire_approved_snapshot` requires explicit reviewed mapping rows and does not publish or advance pointers. It is a callable integration primitive, not an authorized workflow dispatch.

`regime.local_acs5_input.compose_verified_local_acs5` verifies the experimental artifact and approved mapping digest, reads R3 through L-B0's hash-checked read-only adapter, and composes the separate native supplement in memory. Population and income remain independently available Market Context inputs. Price-to-income is derived through existing mechanics when Local price and income are available. This contract does not add payment burden, national mortgage rates, parent-geography values, unsupported permits, feature weights, axis weights, calibration or a regime run. The existing feature builder's date and publication-time limitations still apply.

This draft does **not** install an approved mapping or execute acquisition. Local review must approve exact mappings and inspect the actual official relationships before any acquisition. The current primitives still require an operator to persist reviewed mapping rows and a governed acceptance decision; they do not themselves constitute an authorized end-to-end L-B1 run or point-in-time release reconstruction.

After geographic review and separate acquisition authorization, save the approved candidate mappings as a JSON list, retaining all candidate fields and adding `reviewer_disposition: approved`, a nonempty `reviewer`, and the `acceptance_identity` from the candidate acceptance file. For a single approved vintage, the manual `scripts/build_local_acs5_supplement.py` verifies the archive, acceptance and reviewed subset against the generated Local manifest, performs only those exact ACS5 requests, and writes a new physical artifact inside `artifacts/local_acs5_experimental/`. See `--help`. It does not mutate the accepted R3 or publish. Do not invoke it as part of this gate.
