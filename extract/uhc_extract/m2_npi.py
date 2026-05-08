"""Milestone 2 - Lab NPI list from NPPES.

Downloads the most recent NPPES monthly dissemination zip, streams the
provider data CSV without full-disk extraction, and filters to NPIs whose
primary taxonomy is an organizational laboratory (291U00000X or 293D00000X
per current NUCC v25.1).

Excludes:
- Individual NPIs (Entity Type Code = 1) — NUCC 291U/293D are Non-Individual.
- Deactivated NPIs (NPI Deactivation Date populated and not later
  reactivated).
"""
from __future__ import annotations

import csv
import io
import json
import time
import zipfile
from pathlib import Path

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .paths import M2_DIR, MRF_SCRATCH, ensure_dirs


NPPES_INDEX_URL = "https://download.cms.gov/nppes/NPI_Files.html"
NPPES_BASE = "https://download.cms.gov/nppes/"
NUCC_CSV_URL = "https://www.nucc.org/images/stories/CSV/nucc_taxonomy_251.csv"

LAB_TAXONOMIES = {"291U00000X", "293D00000X"}

_BROWSER_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)


def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": _BROWSER_UA})
    retry = Retry(
        total=4,
        backoff_factor=2.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=retry)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


def discover_latest_monthly() -> tuple[str, int]:
    s = _session()
    r = s.get(NPPES_INDEX_URL, timeout=30)
    r.raise_for_status()
    html = r.text
    import re

    candidates = re.findall(
        r"id='DDSMTH\.ZIP\.D'\s+href='\./([^']+\.zip)'[^<]*<[^>]*>([^<]+)</a>"
        r"\s*-\s*ZIP\s*format\s*\(([\d,\.]+)\s*([KMG]B)\)",
        html,
    )
    if not candidates:
        m = re.search(
            r"href='\./(NPPES_Data_Dissemination_[A-Za-z0-9_]+_V\d+\.zip)'",
            html,
        )
        if not m:
            raise RuntimeError("Could not locate NPPES monthly file in NPI_Files.html")
        return m.group(1), 0
    fname, _label, sz_str, unit = candidates[0]
    sz = float(sz_str.replace(",", ""))
    factor = {"KB": 1024, "MB": 1024**2, "GB": 1024**3}[unit]
    return fname, int(sz * factor)


def download_monthly(filename: str, expected_bytes: int = 0) -> Path:
    out = MRF_SCRATCH.parent / filename
    if out.exists() and out.stat().st_size > 100_000_000:
        print(f"[m2] reusing {out} ({out.stat().st_size:,} bytes)", flush=True)
        return out
    url = NPPES_BASE + filename
    print(f"[m2] downloading {url}", flush=True)
    s = _session()
    with s.get(url, timeout=600, stream=True) as r:
        r.raise_for_status()
        total = int(r.headers.get("content-length", 0)) or expected_bytes
        downloaded = 0
        last_pct = -1
        started = time.time()
        with out.open("wb") as f:
            for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                if chunk:
                    f.write(chunk)
                    downloaded += len(chunk)
                    if total > 0:
                        pct = int(downloaded * 100 / total)
                        if pct >= last_pct + 5:
                            elapsed = time.time() - started
                            rate = downloaded / 1024 / 1024 / max(elapsed, 0.1)
                            print(
                                f"[m2]   {pct:>3}%  {downloaded/1e9:.2f}/{total/1e9:.2f} GB"
                                f"  {rate:.1f} MB/s",
                                flush=True,
                            )
                            last_pct = pct
    print(f"[m2] done: {out} ({out.stat().st_size:,} bytes)", flush=True)
    return out


def list_zip_contents(zip_path: Path) -> list[tuple[str, int]]:
    with zipfile.ZipFile(zip_path) as zf:
        return [(i.filename, i.file_size) for i in zf.infolist()]


def find_npidata_member(zip_path: Path) -> str:
    with zipfile.ZipFile(zip_path) as zf:
        for n in zf.namelist():
            base = n.rsplit("/", 1)[-1]
            if base.lower().startswith("npidata_pfile_") and base.lower().endswith(".csv"):
                return n
    raise RuntimeError("npidata_pfile CSV not found in NPPES zip")


def _peek_columns(zip_path: Path, member: str) -> list[str]:
    with zipfile.ZipFile(zip_path) as zf:
        with zf.open(member) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
            reader = csv.reader(text)
            return next(reader)


def filter_lab_npis(zip_path: Path, out_path: Path) -> dict:
    member = find_npidata_member(zip_path)
    cols = _peek_columns(zip_path, member)

    # Identify column indices we care about — NPPES schema is stable but
    # we look up by label so a future column addition doesn't break us.
    needed_labels = {
        "NPI",
        "Entity Type Code",
        "Provider Organization Name (Legal Business Name)",
        "Provider Business Practice Location Address State Name",
        "Provider Business Practice Location Address Postal Code",
        "NPI Deactivation Date",
        "NPI Reactivation Date",
    }
    taxonomy_pairs: list[tuple[int, int]] = []
    needed_idx: dict[str, int] = {}
    for i, c in enumerate(cols):
        if c in needed_labels:
            needed_idx[c] = i
    for i in range(1, 16):
        code_col = f"Healthcare Provider Taxonomy Code_{i}"
        sw_col = f"Healthcare Provider Primary Taxonomy Switch_{i}"
        if code_col in cols and sw_col in cols:
            taxonomy_pairs.append((cols.index(code_col), cols.index(sw_col)))

    missing = needed_labels - set(needed_idx)
    if missing:
        raise RuntimeError(f"NPPES schema missing expected columns: {missing}")
    if len(taxonomy_pairs) < 15:
        print(
            f"[m2] WARN only {len(taxonomy_pairs)} taxonomy slots present "
            f"(NPPES schema usually has 15)",
            flush=True,
        )

    print(
        f"[m2] streaming {member}  cols={len(cols)}  "
        f"taxonomy_slots={len(taxonomy_pairs)}",
        flush=True,
    )

    rows_kept: list[dict] = []
    examined = 0
    org_examined = 0
    deactivated = 0
    started = time.time()

    with zipfile.ZipFile(zip_path) as zf:
        with zf.open(member) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
            reader = csv.reader(text)
            next(reader)  # header consumed

            i_npi = needed_idx["NPI"]
            i_etc = needed_idx["Entity Type Code"]
            i_name = needed_idx["Provider Organization Name (Legal Business Name)"]
            i_state = needed_idx["Provider Business Practice Location Address State Name"]
            i_zip = needed_idx["Provider Business Practice Location Address Postal Code"]
            i_deact = needed_idx["NPI Deactivation Date"]
            i_react = needed_idx["NPI Reactivation Date"]

            for row in reader:
                examined += 1
                if examined % 1_000_000 == 0:
                    rate = examined / (time.time() - started)
                    print(
                        f"[m2]   examined {examined:>10,}  "
                        f"orgs={org_examined:,}  kept={len(rows_kept):,}  "
                        f"{rate:>6.0f}/s",
                        flush=True,
                    )

                if row[i_etc] != "2":
                    continue
                org_examined += 1

                primary_tax = ""
                for code_idx, sw_idx in taxonomy_pairs:
                    if sw_idx >= len(row) or code_idx >= len(row):
                        continue
                    if row[sw_idx] == "Y":
                        primary_tax = row[code_idx].strip()
                        break

                if primary_tax not in LAB_TAXONOMIES:
                    continue

                deact = row[i_deact].strip() if i_deact < len(row) else ""
                react = row[i_react].strip() if i_react < len(row) else ""
                if deact and not react:
                    deactivated += 1
                    continue

                rows_kept.append(
                    {
                        "npi": row[i_npi].strip(),
                        "organization_name": row[i_name].strip(),
                        "primary_taxonomy": primary_tax,
                        "taxonomy_description": (
                            "Clinical Medical Laboratory"
                            if primary_tax == "291U00000X"
                            else "Physiological Laboratory"
                        ),
                        "state": row[i_state].strip(),
                        "zip": row[i_zip].strip(),
                    }
                )

    df = pd.DataFrame(rows_kept)
    df["zip"] = df["zip"].str.replace(r"\s+", "", regex=True).str[:5]
    df.to_parquet(out_path, index=False)

    summary = {
        "rows_examined": examined,
        "rows_org_entity_type": org_examined,
        "rows_lab_taxonomy": len(rows_kept) + deactivated,
        "rows_excluded_deactivated": deactivated,
        "rows_kept": len(df),
        "by_taxonomy": df["primary_taxonomy"].value_counts().to_dict(),
        "by_state_top15": df["state"].value_counts().head(15).to_dict(),
    }
    return summary


def run() -> dict:
    ensure_dirs()
    fname, expected = discover_latest_monthly()
    print(f"[m2] latest monthly: {fname}  expected_bytes={expected:,}", flush=True)

    zip_path = download_monthly(fname, expected)
    out_path = M2_DIR / "lab_npis.parquet"
    summary = filter_lab_npis(zip_path, out_path)
    summary["nppes_filename"] = fname
    summary["nppes_zip_bytes"] = zip_path.stat().st_size
    summary["nucc_taxonomy_csv"] = NUCC_CSV_URL
    summary["lab_taxonomies"] = sorted(LAB_TAXONOMIES)

    df = pd.read_parquet(out_path)
    summary["sample_20"] = (
        df.groupby("state", group_keys=False)
        .head(1)
        .head(20)[["npi", "organization_name", "primary_taxonomy", "state", "zip"]]
        .to_dict(orient="records")
    )
    if len(summary["sample_20"]) < 20:
        more = df.head(20 - len(summary["sample_20"]))[
            ["npi", "organization_name", "primary_taxonomy", "state", "zip"]
        ].to_dict(orient="records")
        summary["sample_20"].extend(more)
    (M2_DIR / "checkpoint_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )

    # Optional: clean up the NPPES zip from scratch if disk is tight.
    # Keep for now — useful for re-runs and validation.
    return summary


if __name__ == "__main__":
    s = run()
    print(json.dumps(s, indent=2))
