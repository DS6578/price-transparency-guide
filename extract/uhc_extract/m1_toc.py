"""Milestone 1 — TOC ingestion and commercial filter.

Downloads UHC's master blob inventory, then in parallel walks every per-employer
`_index.json` to extract plan metadata and the in_network_files references.
Joins those references back to the master blob list to recover SAS download URLs
and file sizes. Writes a flat manifest with one row per (plan, MRF) combination.

Filter: commercial = plan_market_type == "group". Other values (individual,
medicare, medicaid) are tagged for the exclusion report.
"""
from __future__ import annotations

import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Iterator

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .paths import M1_DIR, UHC_BLOBS_URL, ensure_dirs


SUFFIX_RE = re.compile(r"_(index\.json|in-network-rates\.json\.gz|allowed-amounts\.json\.gz)$")
DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})_")
COMMERCIAL_MARKET_TYPES = {"group"}
KNOWN_MARKET_TYPES = {"group", "individual", "medicare", "medicaid"}

# Medicare Supplement (Medigap) plans are filed as plan_market_type=group but
# pay secondary to original Medicare and are not the primary commercial lab
# market. Filename patterns observed in UMR/UHC TPA filings.
MEDIGAP_FILENAME_RE = re.compile(
    r"MEDICARE-SUPPLEMENT|MEDICARE-W-|_MEDICARE_|MEDIGAP",
    re.IGNORECASE,
)


@dataclass
class PlanRow:
    plan_name: str
    plan_id: str
    plan_id_type: str
    plan_market_type: str
    plan_sponser_name: str
    issuer_name: str
    reporting_entity_name: str
    reporting_entity_type: str
    index_blob_name: str
    mrf_filename: str
    mrf_size_bytes: int
    mrf_download_url: str
    mrf_description: str


_BROWSER_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)


def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": _BROWSER_UA, "Accept": "application/json,*/*"})
    retry = Retry(
        total=4,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(pool_connections=64, pool_maxsize=64, max_retries=retry)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


def fetch_master_blobs(out_path: Path) -> dict:
    if out_path.exists():
        with out_path.open("rb") as f:
            return json.load(f)
    print(f"[m1] downloading master blob list -> {out_path}", flush=True)
    s = _session()
    r = s.get(UHC_BLOBS_URL, timeout=120)
    r.raise_for_status()
    data = r.json()
    out_path.write_bytes(r.content)
    return data


def categorize_blobs(data: dict) -> dict[str, dict]:
    by_kind = {"index": {}, "in_network": {}, "allowed_amounts": {}, "other": {}}
    for b in data["blobs"]:
        m = SUFFIX_RE.search(b["name"])
        if m:
            kind = {
                "index.json": "index",
                "in-network-rates.json.gz": "in_network",
                "allowed-amounts.json.gz": "allowed_amounts",
            }[m.group(1)]
        else:
            kind = "other"
        by_kind[kind][b["name"]] = b
    return by_kind


def _filename_from_location(location: str) -> str:
    return location.rsplit("/", 1)[-1]


def parse_one_index(
    sess: requests.Session,
    blob: dict,
) -> tuple[list[PlanRow], str | None]:
    try:
        r = sess.get(blob["downloadUrl"], timeout=60)
        r.raise_for_status()
        idx = r.json()
    except Exception as e:
        return [], f"{blob['name']}: {type(e).__name__}: {e}"

    reporting_entity_name = idx.get("reporting_entity_name", "")
    reporting_entity_type = idx.get("reporting_entity_type", "")

    rows: list[PlanRow] = []
    for rs in idx.get("reporting_structure", []) or []:
        plans = rs.get("reporting_plans", []) or []
        in_files = rs.get("in_network_files", []) or []
        if not plans or not in_files:
            continue
        for p in plans:
            for inf in in_files:
                loc = inf.get("location", "")
                fn = _filename_from_location(loc) if loc else ""
                rows.append(
                    PlanRow(
                        plan_name=p.get("plan_name", "") or "",
                        plan_id=p.get("plan_id", "") or "",
                        plan_id_type=p.get("plan_id_type", "") or "",
                        plan_market_type=(p.get("plan_market_type", "") or "").lower(),
                        plan_sponser_name=p.get("plan_sponser_name", "") or "",
                        issuer_name=p.get("issuer_name", "") or "",
                        reporting_entity_name=reporting_entity_name,
                        reporting_entity_type=reporting_entity_type,
                        index_blob_name=blob["name"],
                        mrf_filename=fn,
                        mrf_size_bytes=0,
                        mrf_download_url="",
                        mrf_description=inf.get("description", "") or "",
                    )
                )
    return rows, None


def walk_indices(
    index_blobs: dict,
    in_network_blobs: dict,
    out_rows_path: Path,
    out_errors_path: Path,
    workers: int = 32,
) -> tuple[int, int, int]:
    """Parallel-fetch every plan index, flatten to (plan, mrf) rows, and write
    the manifest as parquet plus an errors log. Returns (total_rows,
    plans_with_mrfs, error_count).
    """
    sess = _session()
    blobs = list(index_blobs.values())
    n = len(blobs)
    print(f"[m1] processing {n:,} index files with {workers} workers", flush=True)

    rows: list[PlanRow] = []
    errors: list[str] = []
    done = 0
    started = time.time()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(parse_one_index, sess, b): b for b in blobs}
        for fut in as_completed(futs):
            done += 1
            try:
                got, err = fut.result()
            except Exception as e:
                got, err = [], f"{futs[fut]['name']}: {type(e).__name__}: {e}"
            if err:
                errors.append(err)
            rows.extend(got)
            if done % 2000 == 0 or done == n:
                rate = done / (time.time() - started)
                pct = 100 * done / n
                print(
                    f"[m1] {done:>6,}/{n:,} ({pct:5.1f}%) "
                    f"rows={len(rows):>8,} errs={len(errors):>4} {rate:5.0f}/s",
                    flush=True,
                )

    # Resolve MRF size + SAS URL by filename lookup
    df = pd.DataFrame([asdict(r) for r in rows])
    if not df.empty:
        in_index = {fn: b for fn, b in in_network_blobs.items()}
        df["mrf_size_bytes"] = df["mrf_filename"].map(
            lambda fn: int(in_index.get(fn, {}).get("size", 0)) if fn else 0
        )
        df["mrf_download_url"] = df["mrf_filename"].map(
            lambda fn: in_index.get(fn, {}).get("downloadUrl", "") if fn else ""
        )

    df.to_parquet(out_rows_path, index=False)
    out_errors_path.write_text("\n".join(errors), encoding="utf-8")
    return len(df), df["index_blob_name"].nunique() if not df.empty else 0, len(errors)


def filter_and_summarize(rows_path: Path, summary_path: Path) -> dict:
    df = pd.read_parquet(rows_path)
    total = len(df)

    # Tag market types
    market_counts = df["plan_market_type"].value_counts(dropna=False).to_dict()
    unknown_types = {k for k in market_counts if k and k not in KNOWN_MARKET_TYPES}

    df_comm = df[df["plan_market_type"].isin(COMMERCIAL_MARKET_TYPES)].copy()
    df_comm = df_comm[df_comm["mrf_filename"].astype(bool)]

    medigap_mask = df_comm["mrf_filename"].str.contains(MEDIGAP_FILENAME_RE, na=False)
    medigap_excluded = df_comm[medigap_mask].copy()
    df_comm = df_comm[~medigap_mask]

    # Distinct MRFs in commercial subset
    distinct_mrfs = df_comm.drop_duplicates(subset=["mrf_filename"])
    total_compressed_bytes = int(distinct_mrfs["mrf_size_bytes"].sum())

    # Sample plan names retained / excluded
    retained_sample = (
        df_comm.drop_duplicates(subset=["plan_name", "issuer_name"])
        .head(10)[["plan_name", "issuer_name", "plan_id", "plan_market_type"]]
        .to_dict(orient="records")
    )
    excluded_sample_rows: list[dict] = []
    for mt in [m for m in ["medicare", "medicaid", "individual"] if m in market_counts]:
        sub = df[df["plan_market_type"] == mt].head(2)
        for _, r in sub.iterrows():
            excluded_sample_rows.append(
                {
                    "plan_name": r["plan_name"],
                    "issuer_name": r["issuer_name"],
                    "plan_id": r["plan_id"],
                    "plan_market_type": r["plan_market_type"],
                    "reason": f"plan_market_type={mt} excluded",
                }
            )
    if len(excluded_sample_rows) < 5:
        for u in list(unknown_types)[: 5 - len(excluded_sample_rows)]:
            sub = df[df["plan_market_type"] == u].head(1)
            for _, r in sub.iterrows():
                excluded_sample_rows.append(
                    {
                        "plan_name": r["plan_name"],
                        "issuer_name": r["issuer_name"],
                        "plan_id": r["plan_id"],
                        "plan_market_type": r["plan_market_type"],
                        "reason": f"unknown plan_market_type={u} excluded",
                    }
                )

    medigap_excluded_mrfs = (
        medigap_excluded["mrf_filename"].nunique() if not medigap_excluded.empty else 0
    )
    medigap_sample = (
        medigap_excluded[["plan_name", "issuer_name", "mrf_filename", "plan_market_type"]]
        .head(5)
        .to_dict(orient="records")
    )

    summary = {
        "total_plan_mrf_rows": total,
        "total_distinct_index_files": int(df["index_blob_name"].nunique()),
        "market_type_counts": {str(k): int(v) for k, v in market_counts.items()},
        "commercial_plan_mrf_rows": int(len(df_comm)),
        "commercial_distinct_mrf_files": int(distinct_mrfs.shape[0]),
        "commercial_total_compressed_bytes": total_compressed_bytes,
        "commercial_total_compressed_human": _human_bytes(total_compressed_bytes),
        "medigap_excluded_rows": int(len(medigap_excluded)),
        "medigap_excluded_mrf_files": int(medigap_excluded_mrfs),
        "medigap_excluded_sample": medigap_sample,
        "sample_retained_plans": retained_sample,
        "sample_excluded_plans": excluded_sample_rows,
    }
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    df_comm.to_parquet(M1_DIR / "manifest_commercial.parquet", index=False)
    distinct_mrfs.to_parquet(M1_DIR / "commercial_distinct_mrfs.parquet", index=False)
    return summary


def _human_bytes(n: int) -> str:
    """Decimal SI units (1 TB = 10^12 bytes), the convention storage vendors
    and users expect. Avoids the TiB/TB confusion."""
    n = float(n)
    for unit in ["B", "KB", "MB", "GB", "TB", "PB"]:
        if abs(n) < 1000.0:
            return f"{n:.2f} {unit}"
        n /= 1000.0
    return f"{n:.2f} EB"


def run() -> dict:
    ensure_dirs()
    blobs_path = M1_DIR / "uhc_master_blobs.json"
    rows_path = M1_DIR / "manifest_all.parquet"
    errors_path = M1_DIR / "index_fetch_errors.txt"
    summary_path = M1_DIR / "checkpoint_summary.json"

    data = fetch_master_blobs(blobs_path)
    by_kind = categorize_blobs(data)
    print(
        f"[m1] master blobs: index={len(by_kind['index']):,} "
        f"in_network={len(by_kind['in_network']):,} "
        f"allowed_amounts={len(by_kind['allowed_amounts']):,} "
        f"other={len(by_kind['other']):,}",
        flush=True,
    )

    if not rows_path.exists():
        walk_indices(
            by_kind["index"], by_kind["in_network"], rows_path, errors_path, workers=32
        )
    else:
        print(f"[m1] reusing existing {rows_path}", flush=True)

    summary = filter_and_summarize(rows_path, summary_path)
    summary["master_blob_counts"] = {
        "index": len(by_kind["index"]),
        "in_network": len(by_kind["in_network"]),
        "allowed_amounts": len(by_kind["allowed_amounts"]),
        "other": len(by_kind["other"]),
    }
    summary["total_in_network_compressed_bytes_all"] = sum(
        int(b.get("size", 0)) for b in by_kind["in_network"].values()
    )
    summary["total_in_network_compressed_human_all"] = _human_bytes(
        summary["total_in_network_compressed_bytes_all"]
    )

    # Orphans: in-network MRFs in the master blob list with no plan-index back-reference
    df_all = pd.read_parquet(rows_path)
    referenced = set(df_all["mrf_filename"].dropna().unique())
    orphan_names = [n for n in by_kind["in_network"] if n not in referenced]
    orphan_size = sum(int(by_kind["in_network"][n].get("size", 0)) for n in orphan_names)
    summary["orphan_in_network_mrfs"] = len(orphan_names)
    summary["orphan_in_network_compressed_bytes"] = orphan_size
    summary["orphan_in_network_compressed_human"] = _human_bytes(orphan_size)
    summary["orphan_sample"] = orphan_names[:5]
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


if __name__ == "__main__":
    s = run()
    print(json.dumps(s, indent=2))
