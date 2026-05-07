# UHC Commercial Lab Rate Extract

One-time extraction tooling for pulling UnitedHealthcare commercial in-network
negotiated rates for clinical laboratory services from UHC's federally-mandated
Transparency in Coverage MRFs (45 CFR 147.211).

Built for a contract negotiation between Orion Laboratories and UHC. The output
is point-in-time market evidence — what UHC actually pays comparable independent
and reference labs nationwide — used to support a counter-proposal anchored to
CMS CLFS parity.

## Source endpoints (discovered)

- Master blob inventory (UHC employer plans):
  `https://transparency-in-coverage.uhc.com/api/v1/uhc/blobs/`
  Returns JSON: `{"blobs":[{"name","downloadUrl","size"},...]}`
  Three blob kinds: `_index.json`, `_in-network-rates.json.gz`, `_allowed-amounts.json.gz`.
- Each `_index.json` follows the CMS TiC index schema:
  `reporting_structure[].reporting_plans[]` carry `plan_name`, `plan_id` (EIN),
  `plan_market_type` (group | individual | medicare | medicaid),
  `plan_sponser_name`, `issuer_name`.
  `reporting_structure[].in_network_files[].location` references the rate MRFs.

## Pipeline

1. `m1_toc.py` — download master blob list, walk every `_index.json`, build a
   flat manifest of `(plan_name, ein, market_segment, mrf_url, mrf_size, ...)`
   filtered to commercial (`group`).
2. `m2_npi.py` — pull NPPES monthly file, filter to lab taxonomies (`291U*`,
   `293D*`), output a clean NPI lookup.
3. `m3_parse_rates.py` — stream-parse each commercial in-network MRF with
   `ijson`, keep only matches against the target CPT list, flatten to row form,
   write partitioned parquet, delete the raw MRF after parsing.
4. `m4_validate.py` — spot-check 10 random rows back to source, %CLFS sanity
   check, optional internal-contract validation.
5. `m5_build_excel.py` — produce `.xlsx`/`.csv`/`.parquet` deliverables under
   `outputs/`.

## Operating constraints (current run)

- Container disk: ~31 GB free. Total compressed UHC commercial in-network MRFs
  for 2026-05-01 = **71.9 TB**. Full nationwide pull is infeasible here; this
  run will produce the manifest in full and, for downstream milestones, work
  on a representative sample with the limit explicit in the methodology sheet.
- Run as one-time. No refresh, no scheduler.
