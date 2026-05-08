"""Milestone 4 - validation.

Two checks (the third, internal-contract validation, was waived for this run):

1. Spot-check: pull 10 random rows from the joined output. For each, re-open
   the source MRF JSON, locate the record, and confirm the rate matches.
2. % CLFS sanity check: for the top 25 output CPTs by row count, compute UHC
   commercial rate as % of 2026 CLFS national limit. Flag anything outside
   the 30-200% range as suspect.
"""
from __future__ import annotations

import csv
import gzip
import io
import json
import random
import time
import zipfile
from pathlib import Path
from typing import Iterable

import ijson
import pandas as pd
import requests

from .paths import M2_DIR, M3_DIR, M4_DIR, MRF_SCRATCH, ensure_dirs

CLFS_ZIP_URL = "https://www.cms.gov/files/zip/26clabq2.zip"
_BROWSER_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)


def fetch_clfs() -> pd.DataFrame:
    out_zip = MRF_SCRATCH.parent / "26clabq2.zip"
    if not out_zip.exists() or out_zip.stat().st_size < 100_000:
        print(f"[m4] downloading {CLFS_ZIP_URL}", flush=True)
        r = requests.get(CLFS_ZIP_URL, headers={"User-Agent": _BROWSER_UA}, timeout=60)
        r.raise_for_status()
        out_zip.write_bytes(r.content)
    with zipfile.ZipFile(out_zip) as zf:
        csv_name = next(
            n for n in zf.namelist() if n.lower().endswith(".csv") and "puf" in n.lower()
        )
        with zf.open(csv_name) as f:
            text = io.TextIOWrapper(f, encoding="utf-8", newline="")
            # Skip the 3-line preamble; header is on line 4.
            for _ in range(3):
                next(text)
            reader = csv.DictReader(text)
            rows = []
            for r in reader:
                if not r.get("HCPCS"):
                    continue
                try:
                    rate = float(r["RATE"])
                except (TypeError, ValueError):
                    continue
                rows.append(
                    {
                        "billing_code": r["HCPCS"].strip(),
                        "clfs_modifier": (r.get("MOD") or "").strip(),
                        "clfs_rate": rate,
                        "clfs_short_desc": (r.get("SHORTDESC") or "").strip(),
                    }
                )
    df = pd.DataFrame(rows)
    # Use unmodifier price as the headline rate; if a code has both modifier
    # and unmodified rows, prefer unmodified for % CLFS computation.
    df_main = (
        df.sort_values(["billing_code", "clfs_modifier"])
        .groupby("billing_code", as_index=False)
        .first()
    )
    return df_main


def _download_once(url: str, local: Path) -> None:
    if local.exists() and local.stat().st_size > 1000:
        return
    with requests.get(
        url, headers={"User-Agent": _BROWSER_UA}, timeout=600, stream=True
    ) as r:
        r.raise_for_status()
        with local.open("wb") as f:
            for chunk in r.iter_content(chunk_size=4 * 1024 * 1024):
                if chunk:
                    f.write(chunk)


def _spot_check_one_mrf(
    mrf_path: Path, mrf_filename: str, targets: pd.DataFrame
) -> list[dict]:
    """Verify all `targets` (rows from rates_lab_only) against one MRF.
    Single pass: collect refs, then walk in_network once, matching against
    a {(billing_code, npi): expected_rate} index."""
    from .m3_parse_rates import _collect_provider_references

    index: dict[tuple[str, str], dict] = {}
    for _, row in targets.iterrows():
        index[(str(row["billing_code"]), str(row["npi"]))] = {
            "billing_code": str(row["billing_code"]),
            "npi": str(row["npi"]),
            "expected_rate": float(row["negotiated_rate"]),
            "plan_name": row.get("plan_name", ""),
            "mrf_filename": mrf_filename,
            "pass": False,
            "source_rate": None,
        }
    pending_codes = {bc for bc, _ in index.keys()}

    refs = _collect_provider_references(mrf_path)
    with gzip.open(mrf_path, "rb") as fp:
        for item in ijson.items(fp, "in_network.item"):
            bc = str(item.get("billing_code", "")).strip()
            if bc not in pending_codes:
                continue
            for nr in item.get("negotiated_rates", []) or []:
                npis_in_group: set[str] = set()
                for pg in nr.get("provider_groups", []) or []:
                    for n in pg.get("npi", []) or []:
                        npis_in_group.add(str(n))
                for gid in nr.get("provider_references", []) or []:
                    for n, _t in refs.get(int(gid), []):
                        npis_in_group.add(n)
                rates_for_group: list[float] = []
                for price in nr.get("negotiated_prices", []) or []:
                    try:
                        rates_for_group.append(float(price.get("negotiated_rate", 0)))
                    except (TypeError, ValueError):
                        continue
                for npi in npis_in_group:
                    key = (bc, npi)
                    if key in index and not index[key]["pass"]:
                        for src_rate in rates_for_group:
                            if abs(src_rate - index[key]["expected_rate"]) < 0.01:
                                index[key]["pass"] = True
                                index[key]["source_rate"] = src_rate
                                break

    results = list(index.values())
    for r in results:
        if not r["pass"] and r["source_rate"] is None:
            r["error"] = "billing_code+npi+rate tuple not found in source MRF"
    return results


def spot_check(rates_path: Path, n: int = 10, seed: int = 42) -> list[dict]:
    """Sample n rows stratified across source MRFs; for each MRF, verify
    all sampled rows in a single re-pass over the MRF (avoids re-download
    per row)."""
    df = pd.read_parquet(rates_path)
    if df.empty:
        return [{"status": "no_rows_to_check"}]

    by_mrf = df.groupby("source_mrf_filename", group_keys=False).apply(
        lambda g: g.sample(n=min(1, len(g)), random_state=seed)
    )
    pool = by_mrf.reset_index(drop=True)
    if len(pool) < n:
        more = df.drop(pool.index, errors="ignore").sample(
            n=min(n - len(pool), len(df) - len(pool)), random_state=seed
        )
        pool = pd.concat([pool, more])
    pool = pool.head(n).reset_index(drop=True)

    results: list[dict] = []
    for mrf_filename, group in pool.groupby("source_mrf_filename"):
        url = group.iloc[0]["source_mrf_url"]
        local = MRF_SCRATCH / mrf_filename
        try:
            print(f"[m4] re-fetching {mrf_filename} for {len(group)} spot-check(s)", flush=True)
            _download_once(url, local)
            mrf_results = _spot_check_one_mrf(local, mrf_filename, group)
            results.extend(mrf_results)
        except Exception as e:
            for _, row in group.iterrows():
                results.append({
                    "mrf_filename": mrf_filename,
                    "billing_code": row["billing_code"],
                    "npi": row["npi"],
                    "expected_rate": float(row["negotiated_rate"]),
                    "pass": False,
                    "error": f"{type(e).__name__}: {e}",
                })
        finally:
            if local.exists():
                try:
                    local.unlink()
                except OSError:
                    pass
    return results


def clfs_sanity(rates_path: Path) -> dict:
    df = pd.read_parquet(rates_path)
    if df.empty:
        return {"top25_clfs_pct": [], "suspect_count": 0, "suspect_sample": []}

    clfs = fetch_clfs()
    top25 = (
        df.groupby("billing_code")["negotiated_rate"]
        .agg(["count", "median", "mean"])
        .sort_values("count", ascending=False)
        .head(25)
        .reset_index()
        .merge(clfs[["billing_code", "clfs_rate", "clfs_short_desc"]],
               on="billing_code", how="left")
    )
    top25["pct_of_clfs_median"] = (top25["median"] / top25["clfs_rate"]) * 100
    top25["pct_of_clfs_median"] = top25["pct_of_clfs_median"].round(1)

    # Flag suspects across whole output, not just top 25
    df_with_clfs = df.merge(clfs[["billing_code", "clfs_rate"]], on="billing_code", how="left")
    df_with_clfs = df_with_clfs[df_with_clfs["clfs_rate"].notna() & (df_with_clfs["clfs_rate"] > 0)]
    df_with_clfs["pct_clfs"] = df_with_clfs["negotiated_rate"] / df_with_clfs["clfs_rate"] * 100
    suspects = df_with_clfs[(df_with_clfs["pct_clfs"] < 30) | (df_with_clfs["pct_clfs"] > 200)]

    return {
        "top25_clfs_pct": top25.to_dict(orient="records"),
        "suspect_count": int(len(suspects)),
        "suspect_pct_of_total": (
            round(100 * len(suspects) / len(df_with_clfs), 2) if len(df_with_clfs) else 0.0
        ),
        "suspect_sample": (
            suspects.sample(min(10, len(suspects)), random_state=42)[
                ["billing_code", "negotiated_rate", "clfs_rate", "pct_clfs",
                 "plan_name", "npi"]
            ].to_dict(orient="records") if len(suspects) else []
        ),
    }


def run() -> dict:
    ensure_dirs()
    rates_path = M3_DIR / "rates_lab_only.parquet"
    if not rates_path.exists():
        return {"status": "no_m3_output"}

    print("[m4] running spot-check (10 rows)...", flush=True)
    spot = spot_check(rates_path, n=10)
    print(f"[m4] spot-check: {sum(1 for r in spot if r.get('pass'))}/{len(spot)} pass", flush=True)

    print("[m4] running %CLFS sanity check...", flush=True)
    clfs = clfs_sanity(rates_path)
    print(
        f"[m4] suspect rows (pct_clfs<30% or >200%): {clfs['suspect_count']:,} "
        f"({clfs['suspect_pct_of_total']}%)",
        flush=True,
    )

    summary = {
        "spot_check": spot,
        "spot_check_pass_count": sum(1 for r in spot if r.get("pass")),
        "spot_check_total": len(spot),
        "clfs_sanity": clfs,
        "internal_contract_validation": "skipped per David's instruction (no tuples provided)",
    }
    (M4_DIR / "checkpoint_summary.json").write_text(
        json.dumps(summary, indent=2, default=str), encoding="utf-8"
    )
    return summary


if __name__ == "__main__":
    s = run()
    print(json.dumps(s, indent=2, default=str))
