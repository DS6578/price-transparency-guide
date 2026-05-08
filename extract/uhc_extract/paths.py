"""Filesystem layout for the extract run."""
from __future__ import annotations
import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

SCRATCH_ROOT = Path(os.environ.get("UHC_SCRATCH", "/home/claude"))
MRF_SCRATCH = SCRATCH_ROOT / "uhc_mrfs"
PARSED_RATES = SCRATCH_ROOT / "parsed_rates"

OUTPUTS = REPO_ROOT / "outputs"
M1_DIR = OUTPUTS / "m1_toc"
M2_DIR = OUTPUTS / "m2_npi"
M3_DIR = OUTPUTS / "m3_rates"
M4_DIR = OUTPUTS / "m4_validation"

UHC_BLOBS_URL = "https://transparency-in-coverage.uhc.com/api/v1/uhc/blobs/"


def ensure_dirs() -> None:
    for p in [MRF_SCRATCH, PARSED_RATES, OUTPUTS, M1_DIR, M2_DIR, M3_DIR, M4_DIR]:
        p.mkdir(parents=True, exist_ok=True)
