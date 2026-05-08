"""Milestone 3 - stream-parse UHC commercial in-network rate MRFs.

Operates against the sampled frame chosen in pick_sample_frame(). Each MRF is
processed as: download to scratch, two-pass ijson stream parse over the gzip
stream (pass 1 collects provider_references; pass 2 emits flattened rate rows
for billing codes in the lab CPT range), write a parquet shard, delete the
raw MRF. Final step inner-joins all shards against the M2 lab NPI lookup.

Schema reference:
- in_network[].billing_code_type / billing_code / negotiated_rates[]
- negotiated_rates[].provider_groups[] {npi: [str], tin: {type, value}}
- negotiated_rates[].provider_references[] -> top-level provider_references
- negotiated_rates[].negotiated_prices[] {negotiated_type, negotiated_rate,
  billing_class, service_code: [str], billing_code_modifier: [str]}
"""
from __future__ import annotations

import gc
import gzip
import json
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import ijson
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .paths import M3_DIR, MRF_SCRATCH, ensure_dirs


_BROWSER_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

LAB_CPT_LO = 80000
LAB_CPT_HI = 89999

CPT_FILTER = re.compile(r"^\d{5}$")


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
    return s


def is_lab_billing_code(billing_code: str | None) -> bool:
    if not billing_code:
        return False
    if not CPT_FILTER.match(billing_code):
        return False
    n = int(billing_code)
    return LAB_CPT_LO <= n <= LAB_CPT_HI


def pick_sample_frame(manifest_path: Path, max_compressed_bytes: int) -> list[dict]:
    """Return ordered list of MRFs to process in this run.

    Priority:
    1. UnitedHealthcare-Insurance-Company main commercial files in 100MB-5GB
       range — these carry Choice Plus / Select Plus / Navigate / Options
       PPO / Charter brand rates.
    2. Then state-specific UHC issuer files in same size range.
    3. Stop once cumulative compressed bytes hit max_compressed_bytes.
    """
    df = pd.read_parquet(manifest_path)
    distinct = df.drop_duplicates(subset=["mrf_filename"]).copy()

    def issuer(n: str) -> str:
        s = n[len("2026-05-01_") :] if n.startswith("2026-05-01_") else n
        for marker in ["_INSURER_", "_Insurer_", "_Third-Party-Administrator_", "_Trust_"]:
            if marker in s:
                return s.split(marker)[0]
        return s.rsplit("_in-network", 1)[0]

    distinct["issuer"] = distinct["mrf_filename"].map(issuer)
    distinct = distinct[distinct["mrf_size_bytes"] > 0]
    distinct = distinct[distinct["mrf_download_url"].astype(bool)]

    in_range = distinct[
        (distinct["mrf_size_bytes"] >= 100_000_000)
        & (distinct["mrf_size_bytes"] <= 5_000_000_000)
    ].copy()
    issuer_priority = [
        "UnitedHealthcare-Insurance-Company",
        "UnitedHealthcare-Insurance-Company-of-New-York",
        "UnitedHealthcare-Plan-of-the-River-Valley--Inc-",
        "UnitedHealthcare-Insurance-Company-of-the-River-Valley",
        "Oxford-Health-Insurance--Inc-",
        "UnitedHealthcare-Freedom-Insurance-Company",
        "United-HealthCare-Services--Inc-",
    ]
    in_range["priority"] = in_range["issuer"].map(
        {n: i for i, n in enumerate(issuer_priority)}
    ).fillna(99)
    in_range = in_range.sort_values(["priority", "mrf_size_bytes"]).reset_index(drop=True)

    selected: list[dict] = []
    cum = 0
    for _, r in in_range.iterrows():
        if cum + r["mrf_size_bytes"] > max_compressed_bytes:
            break
        selected.append(
            {
                "mrf_filename": r["mrf_filename"],
                "mrf_size_bytes": int(r["mrf_size_bytes"]),
                "mrf_download_url": r["mrf_download_url"],
                "issuer": r["issuer"],
            }
        )
        cum += int(r["mrf_size_bytes"])

    return selected


def download_mrf(url: str, dest: Path) -> None:
    s = _session()
    if dest.exists() and dest.stat().st_size > 1000:
        return
    with s.get(url, timeout=600, stream=True) as r:
        r.raise_for_status()
        with dest.open("wb") as f:
            for chunk in r.iter_content(chunk_size=4 * 1024 * 1024):
                if chunk:
                    f.write(chunk)


def _open_gz(path: Path):
    return gzip.open(path, "rb")


def _collect_provider_references(path: Path) -> dict[int, list[tuple[str, str | None]]]:
    """Pass 1 — read provider_references (a list of {provider_group_id,
    provider_groups: [{npi, tin}]}). Returns {gid: [(npi, tin), ...]}.

    Some MRFs use provider_references *as URLs* pointing to external files
    rather than inline groups; those we cannot resolve here and the rates
    referencing them will be dropped with a counter.
    """
    refs: dict[int, list[tuple[str, str | None]]] = {}
    external_refs = 0
    with _open_gz(path) as fp:
        try:
            for rec in ijson.items(fp, "provider_references.item"):
                gid = rec.get("provider_group_id")
                if gid is None:
                    continue
                if "location" in rec and "provider_groups" not in rec:
                    external_refs += 1
                    refs[int(gid)] = []
                    continue
                pairs: list[tuple[str, str | None]] = []
                for pg in rec.get("provider_groups", []) or []:
                    tin = pg.get("tin", {}) or {}
                    tin_val = tin.get("value")
                    for npi in pg.get("npi", []) or []:
                        pairs.append((str(npi), str(tin_val) if tin_val else None))
                refs[int(gid)] = pairs
        except ijson.common.IncompleteJSONError as e:
            print(f"[m3] WARN provider_references incomplete: {e}", flush=True)
    if external_refs:
        print(
            f"[m3] WARN {external_refs} provider_references are external URLs (unresolvable inline)",
            flush=True,
        )
    return refs


@dataclass
class MrfHeader:
    reporting_entity_name: str = ""
    reporting_entity_type: str = ""
    plan_name: str = ""
    plan_id: str = ""
    plan_id_type: str = ""
    plan_market_type: str = ""
    last_updated_on: str = ""
    version: str = ""


def _read_header(path: Path) -> MrfHeader:
    h = MrfHeader()
    with _open_gz(path) as fp:
        for prefix, event, value in ijson.parse(fp):
            if event == "string" and "." not in prefix:
                if prefix == "reporting_entity_name":
                    h.reporting_entity_name = value or ""
                elif prefix == "reporting_entity_type":
                    h.reporting_entity_type = value or ""
                elif prefix == "plan_name":
                    h.plan_name = value or ""
                elif prefix == "plan_id":
                    h.plan_id = str(value) if value else ""
                elif prefix == "plan_id_type":
                    h.plan_id_type = value or ""
                elif prefix == "plan_market_type":
                    h.plan_market_type = value or ""
                elif prefix == "last_updated_on":
                    h.last_updated_on = value or ""
                elif prefix == "version":
                    h.version = value or ""
            if prefix == "in_network" and event == "start_array":
                break
    return h


def _emit_rows_for_mrf(
    path: Path,
    refs: dict[int, list[tuple[str, str | None]]],
    header: MrfHeader,
    mrf_filename: str,
    mrf_url: str,
    extract_date: str,
    npi_allowlist: set[str] | None = None,
) -> Iterator[dict]:
    """Pass 2 — walk in_network[] and emit one row per
    (negotiated_price, npi). If npi_allowlist is given, only emit rows for
    NPIs in the allowlist (saves disk + downstream join work)."""
    with _open_gz(path) as fp:
        for item in ijson.items(fp, "in_network.item"):
            billing_code = str(item.get("billing_code", "")).strip()
            if not is_lab_billing_code(billing_code):
                continue
            billing_code_type = item.get("billing_code_type", "") or ""
            negotiation_arrangement = item.get("negotiation_arrangement", "") or ""
            description = (item.get("description", "") or "")[:255]
            name = (item.get("name", "") or "")[:255]

            for nr in item.get("negotiated_rates", []) or []:
                # Resolve providers: provider_groups inline, then provider_references
                resolved: list[tuple[str, str | None]] = []
                for pg in nr.get("provider_groups", []) or []:
                    tin = pg.get("tin", {}) or {}
                    tin_val = tin.get("value")
                    for npi in pg.get("npi", []) or []:
                        resolved.append((str(npi), str(tin_val) if tin_val else None))
                for gid in nr.get("provider_references", []) or []:
                    resolved.extend(refs.get(int(gid), []))

                if not resolved:
                    continue

                for price in nr.get("negotiated_prices", []) or []:
                    rate = price.get("negotiated_rate")
                    if rate is None:
                        continue
                    try:
                        rate_f = float(rate)
                    except (TypeError, ValueError):
                        continue
                    neg_type = price.get("negotiated_type", "") or ""
                    bcls = price.get("billing_class", "") or ""
                    svc = price.get("service_code", []) or []
                    mods = price.get("billing_code_modifier", []) or []
                    svc_str = ",".join(str(s) for s in svc) if isinstance(svc, list) else str(svc or "")
                    mods_str = ",".join(str(m) for m in mods) if isinstance(mods, list) else str(mods or "")

                    for npi, tin in resolved:
                        if npi_allowlist is not None and npi not in npi_allowlist:
                            continue
                        yield {
                            "extract_date": extract_date,
                            "plan_name": header.plan_name,
                            "plan_ein": header.plan_id,
                            "plan_id_type": header.plan_id_type,
                            "plan_market_segment": header.plan_market_type or "commercial",
                            "reporting_entity_name": header.reporting_entity_name,
                            "billing_code_type": billing_code_type,
                            "billing_code": billing_code,
                            "billing_code_modifier": mods_str,
                            "service_codes": svc_str,
                            "billing_class": bcls,
                            "negotiation_arrangement": negotiation_arrangement,
                            "negotiated_type": neg_type,
                            "negotiated_rate": round(rate_f, 4),
                            "code_name": name,
                            "code_description": description,
                            "npi": npi,
                            "tin": tin or "",
                            "source_mrf_filename": mrf_filename,
                            "source_mrf_url": mrf_url,
                        }


_PARQUET_SCHEMA = pa.schema(
    [
        ("extract_date", pa.string()),
        ("plan_name", pa.string()),
        ("plan_ein", pa.string()),
        ("plan_id_type", pa.string()),
        ("plan_market_segment", pa.string()),
        ("reporting_entity_name", pa.string()),
        ("billing_code_type", pa.string()),
        ("billing_code", pa.string()),
        ("billing_code_modifier", pa.string()),
        ("service_codes", pa.string()),
        ("billing_class", pa.string()),
        ("negotiation_arrangement", pa.string()),
        ("negotiated_type", pa.string()),
        ("negotiated_rate", pa.float64()),
        ("code_name", pa.string()),
        ("code_description", pa.string()),
        ("npi", pa.string()),
        ("tin", pa.string()),
        ("source_mrf_filename", pa.string()),
        ("source_mrf_url", pa.string()),
    ]
)


def _write_shard(rows: list[dict], shard_path: Path) -> None:
    if not rows:
        shard_path.touch()
        return
    table = pa.Table.from_pylist(rows, schema=_PARQUET_SCHEMA)
    pq.write_table(table, shard_path, compression="zstd")


def process_one_mrf(
    mrf: dict,
    extract_date: str,
    chunk_rows: int = 200_000,
    npi_allowlist: set[str] | None = None,
) -> dict:
    """Download, parse, write shards, delete."""
    fn = mrf["mrf_filename"]
    url = mrf["mrf_download_url"]
    out_dir = M3_DIR / "shards"
    out_dir.mkdir(parents=True, exist_ok=True)

    sentinel = out_dir / f"{fn}.done"
    if sentinel.exists():
        rows = int(sentinel.read_text().strip() or "0")
        return {"mrf_filename": fn, "rows": rows, "status": "skipped_already_done"}

    raw = MRF_SCRATCH / fn
    started = time.time()
    try:
        print(f"[m3] downloading {fn}  ({mrf['mrf_size_bytes']/1e9:.2f} GB)", flush=True)
        download_mrf(url, raw)
        dl_t = time.time() - started

        print(f"[m3]   pass 1: provider_references", flush=True)
        refs = _collect_provider_references(raw)
        print(f"[m3]     resolved {len(refs):,} provider_references", flush=True)

        print(f"[m3]   pass 2: in_network header", flush=True)
        header = _read_header(raw)
        if not header.plan_market_type:
            header.plan_market_type = "commercial"

        print(f"[m3]   pass 2: in_network items (lab CPTs only)", flush=True)
        shard_idx = 0
        total_rows = 0
        in_network_examined = 0
        last_log = time.time()
        chunk: list[dict] = []
        for row in _emit_rows_for_mrf(
            raw, refs, header, fn, url, extract_date, npi_allowlist=npi_allowlist
        ):
            chunk.append(row)
            total_rows += 1
            if len(chunk) >= chunk_rows:
                shard_path = out_dir / f"{fn}__{shard_idx:04d}.parquet"
                _write_shard(chunk, shard_path)
                shard_idx += 1
                chunk = []
                if time.time() - last_log > 10:
                    print(
                        f"[m3]     rows so far: {total_rows:,}  shards: {shard_idx}",
                        flush=True,
                    )
                    last_log = time.time()
        if chunk:
            shard_path = out_dir / f"{fn}__{shard_idx:04d}.parquet"
            _write_shard(chunk, shard_path)

        sentinel.write_text(str(total_rows))
        elapsed = time.time() - started
        return {
            "mrf_filename": fn,
            "rows": total_rows,
            "shards": shard_idx + (1 if chunk else 0),
            "download_seconds": round(dl_t, 1),
            "total_seconds": round(elapsed, 1),
            "status": "ok",
        }
    except Exception as e:
        return {
            "mrf_filename": fn,
            "rows": 0,
            "status": f"error: {type(e).__name__}: {e}",
        }
    finally:
        if raw.exists():
            try:
                raw.unlink()
            except OSError:
                pass
        gc.collect()


def join_with_lab_npis(shards_dir: Path, lab_npi_path: Path, out_path: Path) -> dict:
    """Inner-join all shards against the lab NPI lookup. Streams to keep
    memory bounded for large outputs."""
    lab_df = pd.read_parquet(lab_npi_path)
    lab_set = set(lab_df["npi"].astype(str).tolist())
    print(f"[m3] joining: {len(lab_set):,} lab NPIs as filter", flush=True)

    shards = sorted([p for p in shards_dir.glob("*.parquet") if p.stat().st_size > 0])
    if not shards:
        return {"shards": 0, "rows_before_join": 0, "rows_after_join": 0}

    rows_before = 0
    rows_after = 0
    writer = None
    try:
        for sh in shards:
            t = pq.read_table(sh)
            df = t.to_pandas()
            rows_before += len(df)
            df = df[df["npi"].isin(lab_set)]
            rows_after += len(df)
            if df.empty:
                continue
            df = df.merge(
                lab_df,
                on="npi",
                how="left",
            )
            tab = pa.Table.from_pandas(df, preserve_index=False)
            if writer is None:
                writer = pq.ParquetWriter(out_path, tab.schema, compression="zstd")
            writer.write_table(tab)
    finally:
        if writer is not None:
            writer.close()
    return {
        "shards": len(shards),
        "rows_before_join": rows_before,
        "rows_after_join": rows_after,
    }


def run(
    max_compressed_bytes: int = 25 * 1024**3,
    sample_frame_override: list[dict] | None = None,
) -> dict:
    ensure_dirs()
    from .paths import M1_DIR, M2_DIR

    manifest = M1_DIR / "manifest_commercial.parquet"
    lab_npis_path = M2_DIR / "lab_npis.parquet"

    if sample_frame_override is not None:
        sample_frame = sample_frame_override
    else:
        sample_frame = pick_sample_frame(manifest, max_compressed_bytes)
    print(f"[m3] sample frame: {len(sample_frame)} MRFs", flush=True)
    for s in sample_frame:
        print(f"[m3]   {s['mrf_size_bytes']:>12,}  {s['issuer'][:30]:30s}  {s['mrf_filename'][:80]}", flush=True)

    lab_df = pd.read_parquet(lab_npis_path)
    npi_allowlist = set(lab_df["npi"].astype(str).tolist())
    print(f"[m3] applying inline NPI filter: {len(npi_allowlist):,} lab NPIs", flush=True)

    extract_date = "2026-05-07"
    results: list[dict] = []
    for mrf in sample_frame:
        r = process_one_mrf(mrf, extract_date, npi_allowlist=npi_allowlist)
        print(f"[m3] done: {r}", flush=True)
        results.append(r)

    join_summary = join_with_lab_npis(
        M3_DIR / "shards",
        lab_npis,
        M3_DIR / "rates_lab_only.parquet",
    )

    df_lab = pd.read_parquet(M3_DIR / "rates_lab_only.parquet") if (M3_DIR / "rates_lab_only.parquet").exists() else pd.DataFrame()

    summary = {
        "sample_frame_files": len(sample_frame),
        "sample_frame_compressed_bytes": sum(s["mrf_size_bytes"] for s in sample_frame),
        "per_file_results": results,
        "join_summary": join_summary,
    }

    if not df_lab.empty:
        top25 = (
            df_lab.groupby("billing_code")["negotiated_rate"]
            .agg(["count", "mean", lambda x: x.quantile(0.25), "median",
                  lambda x: x.quantile(0.75), lambda x: x.quantile(0.9)])
            .rename(columns={"<lambda_0>": "p25", "<lambda_1>": "p75", "<lambda_2>": "p90"})
            .sort_values("count", ascending=False)
            .head(25)
            .reset_index()
        )
        # rename cleanly
        top25.columns = ["billing_code", "row_count", "mean", "p25", "p50", "p75", "p90"]
        summary["top25_lab_cpts"] = top25.to_dict(orient="records")
        summary["distinct_npis_in_output"] = int(df_lab["npi"].nunique())
        summary["distinct_plans_in_output"] = int(df_lab["plan_name"].nunique())
    else:
        summary["top25_lab_cpts"] = []
        summary["distinct_npis_in_output"] = 0
        summary["distinct_plans_in_output"] = 0

    (M3_DIR / "checkpoint_summary.json").write_text(
        json.dumps(summary, indent=2, default=str), encoding="utf-8"
    )
    return summary


if __name__ == "__main__":
    s = run()
    print(json.dumps(s, indent=2, default=str))
