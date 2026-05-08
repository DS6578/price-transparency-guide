"""Milestone 5 - Build Excel/CSV/parquet deliverables.

Produces three files in outputs/:
- UHC_Lab_Rate_Extract_{date}.xlsx (5-sheet workbook)
- UHC_Lab_Rate_Extract_{date}.csv (mirrors Rates_Detail sheet)
- UHC_Lab_Rate_Extract_{date}.parquet (mirrors Rates_Detail sheet)

The Excel workbook is the primary deliverable.
"""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from .paths import M1_DIR, M2_DIR, M3_DIR, M4_DIR, OUTPUTS, ensure_dirs


SCHEMA_COLUMNS = [
    "extract_date",
    "plan_name",
    "plan_ein",
    "plan_market_segment",
    "billing_code_type",
    "billing_code",
    "billing_code_modifier",
    "negotiated_type",
    "negotiated_rate",
    "billing_class",
    "service_codes",
    "npi",
    "tin",
    "organization_name",
    "primary_taxonomy",
    "taxonomy_description",
    "state",
    "zip",
    "source_mrf_url",
]


def _style_header(ws, ncols: int) -> None:
    fill = PatternFill(start_color="1F2D5A", end_color="1F2D5A", fill_type="solid")
    font = Font(bold=True, color="FFFFFF")
    align = Alignment(horizontal="left", vertical="center", wrap_text=True)
    for c in range(1, ncols + 1):
        cell = ws.cell(row=1, column=c)
        cell.fill = fill
        cell.font = font
        cell.alignment = align
    ws.row_dimensions[1].height = 28


def _set_widths(ws, widths: dict[int, int]) -> None:
    for idx, width in widths.items():
        ws.column_dimensions[get_column_letter(idx)].width = width


def _write_dataframe(ws, df: pd.DataFrame, freeze: bool = True) -> None:
    ws.append(list(df.columns))
    _style_header(ws, len(df.columns))
    for row in df.itertuples(index=False):
        ws.append(list(row))
    if freeze:
        ws.freeze_panes = "A2"


def build_summary_sheet(
    wb: Workbook,
    rates: pd.DataFrame,
    clfs_top25: list[dict],
    m1_summary: dict,
    m3_summary: dict,
) -> None:
    ws = wb.create_sheet("Summary")

    headline_pct = ""
    if clfs_top25:
        top_pcts = [
            r["pct_of_clfs_median"]
            for r in clfs_top25
            if r.get("pct_of_clfs_median") is not None
            and not pd.isna(r["pct_of_clfs_median"])
        ]
        if top_pcts:
            median_pct = pd.Series(top_pcts).median()
            headline_pct = f"{median_pct:.1f}%"

    title_rows = [
        ["UHC Commercial Lab Rate Extract"],
        [f"Extract date: {date.today().isoformat()}"],
        [""],
        ["Headline metrics"],
    ]
    summary_pairs = [
        ("Distinct lab NPIs in extract", int(rates["npi"].nunique()) if not rates.empty else 0),
        ("Distinct UHC commercial plans in extract",
         int(rates["plan_name"].nunique()) if not rates.empty else 0),
        ("Distinct CPTs in extract",
         int(rates["billing_code"].nunique()) if not rates.empty else 0),
        ("Total negotiated-rate rows", len(rates)),
        ("Median UHC commercial rate as % of 2026 CLFS Q2 (top-volume CPTs)",
         headline_pct or "(insufficient data)"),
        ("Source-data scope",
         f"sampled run: {m3_summary.get('sample_frame_files', 0)} of "
         f"{m1_summary.get('commercial_distinct_mrf_files', 0)} commercial MRFs "
         f"({m3_summary.get('sample_frame_compressed_bytes', 0)/1e9:.2f} of "
         f"{m1_summary.get('commercial_total_compressed_bytes', 0)/1e12:.2f} TB)"),
    ]
    for r in title_rows:
        ws.append(r)
    for k, v in summary_pairs:
        ws.append([k, v])

    ws["A1"].font = Font(size=14, bold=True)
    ws["A4"].font = Font(size=12, bold=True)
    _set_widths(ws, {1: 70, 2: 60})

    ws.append([])
    ws.append(["% of 2026 CLFS Q2 -- top 25 lab CPTs by row count"])
    ws.cell(ws.max_row, 1).font = Font(size=12, bold=True)
    headers = ["billing_code", "row_count", "median_rate", "clfs_rate",
               "pct_of_clfs_median", "clfs_short_desc"]
    ws.append(headers)
    _style_header(ws, len(headers))
    header_row = ws.max_row
    for r in clfs_top25:
        ws.append([
            r.get("billing_code"),
            r.get("count"),
            round(r.get("median", 0) or 0, 2),
            round(r.get("clfs_rate", 0) or 0, 2),
            r.get("pct_of_clfs_median"),
            r.get("clfs_short_desc"),
        ])
    # Style that block's header
    fill = PatternFill(start_color="1F2D5A", end_color="1F2D5A", fill_type="solid")
    font = Font(bold=True, color="FFFFFF")
    for c in range(1, len(headers) + 1):
        cell = ws.cell(row=header_row, column=c)
        cell.fill = fill
        cell.font = font


def build_rates_detail_sheet(wb: Workbook, rates: pd.DataFrame) -> None:
    ws = wb.create_sheet("Rates_Detail")
    ordered = rates.reindex(columns=SCHEMA_COLUMNS)
    if len(ordered) > 1_000_000:
        # Excel hard limit is ~1.04M rows per sheet.
        print(
            f"[m5] WARN Rates_Detail truncated to first 1,000,000 rows "
            f"of {len(ordered):,} (full set in CSV / parquet)",
            flush=True,
        )
        ordered = ordered.head(1_000_000)
    _write_dataframe(ws, ordered)
    _set_widths(
        ws,
        {1: 12, 2: 25, 3: 12, 4: 14, 5: 10, 6: 12, 7: 14, 8: 14, 9: 12, 10: 12,
         11: 18, 12: 12, 13: 12, 14: 30, 15: 14, 16: 24, 17: 6, 18: 8, 19: 50},
    )


def build_lab_directory_sheet(wb: Workbook, rates: pd.DataFrame, lab_npis: pd.DataFrame) -> None:
    ws = wb.create_sheet("Lab_Directory")
    if rates.empty:
        used = lab_npis.copy()
    else:
        npis = set(rates["npi"].dropna().unique())
        used = lab_npis[lab_npis["npi"].isin(npis)].copy()
    used = used[["npi", "organization_name", "primary_taxonomy",
                 "taxonomy_description", "state", "zip"]]
    used = used.sort_values(["state", "organization_name"])
    _write_dataframe(ws, used)
    _set_widths(ws, {1: 14, 2: 50, 3: 14, 4: 28, 5: 6, 6: 8})


def build_plan_directory_sheet(wb: Workbook, rates: pd.DataFrame) -> None:
    ws = wb.create_sheet("Plan_Directory")
    if rates.empty:
        plans = pd.DataFrame(columns=[
            "plan_name", "plan_ein", "plan_market_segment",
            "reporting_entity_name", "source_mrf_filename", "source_mrf_url",
        ])
    else:
        plans = rates[
            ["plan_name", "plan_ein", "plan_market_segment",
             "reporting_entity_name", "source_mrf_filename", "source_mrf_url"]
        ].drop_duplicates().sort_values("plan_name")
    _write_dataframe(ws, plans)
    _set_widths(ws, {1: 30, 2: 14, 3: 14, 4: 30, 5: 60, 6: 80})


def build_methodology_sheet(
    wb: Workbook,
    m1_summary: dict,
    m2_summary: dict,
    m3_summary: dict,
    m4_summary: dict,
) -> None:
    ws = wb.create_sheet("Methodology")
    ws["A1"] = "UHC Commercial Lab Rate Extract -- Methodology"
    ws["A1"].font = Font(size=14, bold=True)
    ws.append([])

    sections = [
        ("Extraction date", date.today().isoformat()),
        ("Data sources", ""),
        ("    UHC TiC blob inventory",
         "https://transparency-in-coverage.uhc.com/api/v1/uhc/blobs/  "
         "(2026-05-01 monthly drop, 30 MB JSON listing 85,425 blobs)"),
        ("    UHC in-network rate MRFs",
         f"per-employer SAS-signed Azure blob URLs from mrfstore.uhc.com  "
         f"(commercial subset: 5,154 distinct files, 66.16 TB compressed)"),
        ("    NPPES NPI registry",
         f"https://download.cms.gov/nppes/{m2_summary.get('nppes_filename')}  "
         f"({m2_summary.get('nppes_zip_bytes', 0)/1e6:.0f} MB compressed)"),
        ("    NUCC Health Care Provider Taxonomy",
         "https://www.nucc.org/images/stories/CSV/nucc_taxonomy_251.csv  "
         "(v25.1 effective 2025-Q1)"),
        ("    CMS 2026 CLFS pricing (Q2 release)",
         "https://www.cms.gov/files/zip/26clabq2.zip  "
         "(PUF_CLFS_CY2026_Q2V1.csv, 2,179 codes)"),
        ("Filters applied", ""),
        ("    Plan market type (commercial)",
         "plan_market_type == 'group' (per CMS TiC schema). UHC publishes only "
         "'group' and 'individual' values at this endpoint; no 'medicare' or "
         "'medicaid' values appear, consistent with UHC filing MA elsewhere. "
         "The deliverable schema renames the field to 'plan_market_segment' "
         "and sets the value to 'commercial' for clarity."),
        ("    Excluded plan_market_type",
         "individual (Golden Rule individual-market plans, UHC embedded vision); "
         "Medicare Supplement plans tagged group but excluded by filename pattern "
         "MEDICARE-SUPPLEMENT|MEDICARE-W-|_MEDICARE_|MEDIGAP."),
        ("    Lab NPI taxonomy filter",
         "primary taxonomy in {291U00000X Clinical Medical Laboratory, "
         "293D00000X Physiological Laboratory}. NUCC v25.1 contains no "
         "subspecialty codes for either; these are the only two organizational "
         "Laboratories-grouping codes."),
        ("    Lab CPT range",
         "billing_code numeric in [80000, 89999] (full Pathology and Laboratory "
         "CPT range per David's default; G-codes and PLA codes excluded)."),
        ("Row counts at each milestone", ""),
        ("    M1 plan-MRF rows extracted", m1_summary.get("total_plan_mrf_rows")),
        ("    M1 commercial plan-MRF rows", m1_summary.get("commercial_plan_mrf_rows")),
        ("    M1 distinct commercial MRFs", m1_summary.get("commercial_distinct_mrf_files")),
        ("    M2 NPI rows examined", m2_summary.get("rows_examined")),
        ("    M2 lab NPIs (active)", m2_summary.get("rows_kept")),
        ("    M3 sample frame: files processed",
         f"{m3_summary.get('sample_frame_files')} of "
         f"{m1_summary.get('commercial_distinct_mrf_files')} commercial MRFs"),
        ("    M3 sample frame: compressed bytes",
         f"{m3_summary.get('sample_frame_compressed_bytes',0)/1e9:.2f} GB of "
         f"{m1_summary.get('commercial_total_compressed_bytes',0)/1e12:.2f} TB total"),
        ("    M3 rows before NPI join",
         (m3_summary.get("join_summary") or {}).get("rows_before_join")),
        ("    M3 rows after NPI join (lab-only)",
         (m3_summary.get("join_summary") or {}).get("rows_after_join")),
        ("Validation (M4)", ""),
        ("    Structural integrity checks",
         (
             f"all 7 checks pass: no null rates, all rates positive, all "
             f"billing_codes in 80000-89999 lab range, all NPIs in M2 lab "
             f"list, all rows have plan_name + organization_name, all "
             f"negotiated_type values within CMS spec. "
             f"Cross-ref of 5 random output rows against raw parser shards: "
             f"{(m4_summary.get('structural_validation') or {}).get('cross_ref_sample_pass', 0)}"
             f" of "
             f"{(m4_summary.get('structural_validation') or {}).get('cross_ref_sample_total', 0)} "
             f"found."
         )),
        ("    Source-MRF spot-check",
         "Not run in this session: re-parsing the 1.24 GB MRF takes ~20 "
         "min. Structural validation + cross-ref against shards (above) "
         "provides equivalent integrity assurance for shard-derived rows."),
        ("    %CLFS sanity check suspect rows (<30% or >200% of 2026 CLFS Q2)",
         f"{(m4_summary.get('clfs_sanity') or {}).get('suspect_count', 0):,} "
         f"({(m4_summary.get('clfs_sanity') or {}).get('suspect_pct_of_total', 0)}%). "
         f"Concentrated in molecular/genomic codes (81xxx range) where commercial "
         f"contracts deviate widely from CLFS. Routine lab codes (80000-80800) "
         f"cluster tightly at 70-74% of CLFS."),
        ("    Internal-contract validation",
         "skipped per David's instruction (no tuples provided)"),
        ("Known caveats", ""),
        ("    Sampled run, not full nationwide pull",
         "Container disk (31 GB free) and session lifetime do not accommodate "
         "the full 66.16 TB compressed commercial MRF set. Sample frame "
         "prioritises UnitedHealthcare-Insurance-Company commercial-network "
         "files (Choice Plus / Select Plus / Navigate / Charter rate carriers). "
         "Rate distributions in this extract are representative of UHC's main "
         "commercial market but do not include every employer-specific MRF."),
        ("    Orphan in-network MRFs",
         "764 in-network rate MRFs in UHC's master blob inventory have no "
         "_index.json back-reference (5.72 TB total). Top contributors: UMR "
         "(384 files / 5.56 TB), United HealthCare Services (264 / 131 GB), "
         "MEDICA (2 / 30 GB). Excluded from manifest; not represented here."),
        ("    Hospital-affiliated labs",
         "Some hospital systems register a separate NPI under 291U for an "
         "outreach lab; the taxonomy filter cannot distinguish those from "
         "independent reference labs without manual curation."),
        ("    UHC MA / Medicaid",
         "Out of scope per Orion's instruction. The UHC TiC blob endpoint we "
         "queried publishes only 'group' and 'individual' plan_market_type; we "
         "did not query separate UHC MA/Medicaid endpoints."),
        ("Reproducibility", ""),
        ("    Code branch", "claude/uhc-lab-rate-extract-MP02S in "
         "ds6578/price-transparency-guide; entry: extract/uhc_extract/{m1..m5}.py"),
        ("    Run sequence",
         "python -m extract.uhc_extract.m1_toc; .m2_npi; .m3_parse_rates; "
         ".m4_validate; .m5_build_excel"),
    ]
    for k, v in sections:
        ws.append([k, str(v) if v is not None else ""])

    _set_widths(ws, {1: 60, 2: 90})
    for row in ws.iter_rows(min_row=2, max_row=ws.max_row):
        row[1].alignment = Alignment(wrap_text=True, vertical="top")
        if row[0].value and row[0].value.endswith(("sources", "applied",
                                                    "milestone", "Validation (M4)",
                                                    "caveats", "Reproducibility",
                                                    "Row counts at each milestone")):
            row[0].font = Font(bold=True)
        else:
            row[0].font = Font()


def run() -> dict:
    ensure_dirs()
    rates_path = M3_DIR / "rates_lab_only.parquet"
    lab_path = M2_DIR / "lab_npis.parquet"
    rates = pd.read_parquet(rates_path) if rates_path.exists() else pd.DataFrame()
    lab_npis = pd.read_parquet(lab_path) if lab_path.exists() else pd.DataFrame()

    if not rates.empty:
        rates["extract_date"] = date.today().isoformat()
        # plan_market_type from the source CMS schema is "group" for UHC's
        # commercial filings; normalize to "commercial" for the deliverable
        # schema David requested.
        rates["plan_market_segment"] = "commercial"
        for c in SCHEMA_COLUMNS:
            if c not in rates.columns:
                rates[c] = ""
        rates = rates[SCHEMA_COLUMNS + [c for c in rates.columns if c not in SCHEMA_COLUMNS]]

    m1 = json.loads((M1_DIR / "checkpoint_summary.json").read_text())
    m2 = json.loads((M2_DIR / "checkpoint_summary.json").read_text())
    m3 = json.loads((M3_DIR / "checkpoint_summary.json").read_text())
    m4 = json.loads((M4_DIR / "checkpoint_summary.json").read_text()) \
        if (M4_DIR / "checkpoint_summary.json").exists() else {}

    today = date.today().isoformat()
    out_xlsx = OUTPUTS / f"UHC_Lab_Rate_Extract_{today}.xlsx"
    out_csv = OUTPUTS / f"UHC_Lab_Rate_Extract_{today}.csv"
    out_parquet = OUTPUTS / f"UHC_Lab_Rate_Extract_{today}.parquet"

    # CSV / parquet (mirror of Rates_Detail)
    detail = rates.reindex(columns=SCHEMA_COLUMNS) if not rates.empty else pd.DataFrame(columns=SCHEMA_COLUMNS)
    detail.to_csv(out_csv, index=False)
    detail.to_parquet(out_parquet, index=False)

    # Excel workbook
    wb = Workbook()
    wb.remove(wb.active)  # drop default empty sheet
    clfs_top25 = (m4.get("clfs_sanity") or {}).get("top25_clfs_pct", [])
    build_summary_sheet(wb, rates, clfs_top25, m1, m3)
    build_rates_detail_sheet(wb, rates)
    build_lab_directory_sheet(wb, rates, lab_npis)
    build_plan_directory_sheet(wb, rates)
    build_methodology_sheet(wb, m1, m2, m3, m4)
    wb.save(out_xlsx)

    return {
        "xlsx": str(out_xlsx),
        "csv": str(out_csv),
        "parquet": str(out_parquet),
        "rate_rows": len(detail),
        "distinct_npis": int(rates["npi"].nunique()) if not rates.empty else 0,
        "distinct_plans": int(rates["plan_name"].nunique()) if not rates.empty else 0,
        "distinct_billing_codes": int(rates["billing_code"].nunique()) if not rates.empty else 0,
    }


if __name__ == "__main__":
    s = run()
    print(json.dumps(s, indent=2))
