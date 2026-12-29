"""Connect ingestion batch manifests to the existing quality validator."""

import json
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from . import quality

ROOT = Path(__file__).resolve().parents[2]
EXPECTED_DATASETS = tuple(quality.SCHEMAS)
MANIFEST_DIR = ROOT / "reports" / "ingestion"


def _read_manifest(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"Invalid ingestion manifest {path}: {error}") from error


def latest_successful_manifest(manifest_dir=MANIFEST_DIR):
    """Return newest valid success by UTC start time, then batch ID/filename."""
    paths = sorted(Path(manifest_dir).glob("batch_*.json"))
    if not paths:
        raise FileNotFoundError(f"No ingestion batch manifests in {manifest_dir}")

    successful = []
    invalid_successes = []
    for path in paths:
        try:
            manifest = _read_manifest(path)
        except ValueError as error:
            # Invalid JSON cannot reliably be classified by status; don't let
            # an unrelated corrupt file block a valid successful candidate.
            continue
        if not isinstance(manifest, dict) or manifest.get("status") != "SUCCESS":
            continue
        try:
            _validate_manifest_entries(manifest)
            raw_timestamp = manifest.get("start_time")
            if not isinstance(raw_timestamp, str) or not raw_timestamp.strip():
                raise ValueError("start_time is missing or empty")
            try:
                timestamp = datetime.fromisoformat(raw_timestamp.replace("Z", "+00:00"))
            except ValueError as error:
                raise ValueError(f"start_time is malformed: {error}") from error
            if timestamp.tzinfo is None or timestamp.utcoffset() is None:
                raise ValueError("start_time must include a timezone")
            timestamp = timestamp.astimezone(timezone.utc)
            batch_id = manifest.get("batch_id")
            if not isinstance(batch_id, str) or not batch_id.strip():
                raise ValueError("missing or invalid batch_id")
            successful.append((timestamp, batch_id, path.name, path, manifest))
        except (ValueError, TypeError) as error:
            invalid_successes.append(f"{path.name}: {error}")
    if invalid_successes:
        details = "; ".join(invalid_successes)
        raise ValueError(f"Malformed successful ingestion manifest(s): {details}")
    if not successful:
        raise ValueError("No successful ingestion batch manifest found")
    # Ties resolve deterministically by lexicographically greatest batch ID,
    # then filename.
    _, _, _, path, manifest = max(successful, key=lambda item: item[:3])
    return path, manifest


def _validate_manifest_entries(manifest):
    if not isinstance(manifest, dict):
        raise ValueError("manifest must be a JSON object")
    reports = manifest.get("datasets")
    if not isinstance(reports, list):
        raise ValueError("datasets must be a list")
    by_name = {}
    for index, report in enumerate(reports):
        if not isinstance(report, dict):
            raise ValueError(f"datasets[{index}] must be an object")
        name = report.get("dataset")
        if not isinstance(name, str) or not name:
            raise ValueError(f"datasets[{index}].dataset must be a non-empty string")
        if name not in EXPECTED_DATASETS:
            raise ValueError(f"unknown dataset name: {name}")
        if name in by_name:
            raise ValueError(f"duplicate dataset report: {name}")
        for field in ("batch_id", "status", "bronze_path"):
            if field not in report:
                raise ValueError(f"dataset {name} missing required field: {field}")
        by_name[name] = report
    missing = set(EXPECTED_DATASETS) - set(by_name)
    if missing:
        raise ValueError(f"missing datasets: {', '.join(sorted(missing))}")
    return by_name


def resolve_bronze_paths(manifest, root=ROOT):
    """Validate the batch contract and safely resolve each dataset CSV path."""
    if not isinstance(manifest, dict) or manifest.get("status") != "SUCCESS":
        raise ValueError("Ingestion batch status must be SUCCESS")
    batch_id = manifest.get("batch_id")
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("Manifest batch_id must be a non-empty string")
    by_name = _validate_manifest_entries(manifest)

    root = Path(root).resolve()
    resolved = {}
    for name in EXPECTED_DATASETS:
        report = by_name[name]
        if report.get("status") != "SUCCESS":
            raise ValueError(f"Dataset {name} ingestion status must be SUCCESS")
        if report.get("batch_id") != batch_id:
            raise ValueError(f"Dataset {name} batch_id does not match manifest")
        raw_path = report.get("bronze_path")
        if not raw_path:
            raise ValueError(f"Dataset {name} has no bronze_path")
        relative = Path(raw_path)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError(f"Unsafe Bronze path for {name}: {raw_path}")
        candidate = root / relative
        if candidate.name != f"{name}.csv":
            raise ValueError(f"Missing or invalid Bronze CSV for {name}: {raw_path}")
        path = candidate.resolve()
        if not path.is_relative_to(root):
            raise ValueError(f"Bronze path escapes repository for {name}: {raw_path}")
        if not path.is_file():
            raise ValueError(f"Missing or invalid Bronze CSV for {name}: {raw_path}")
        resolved[name] = path
    return resolved


def validate_latest_batch(output, policy, manifest_dir=MANIFEST_DIR, root=ROOT):
    """Stage links to the six Bronze CSVs and call quality.validate_batch()."""
    _, manifest = latest_successful_manifest(manifest_dir)
    paths = resolve_bronze_paths(manifest, root)
    with tempfile.TemporaryDirectory(prefix="carebridge-quality-") as staging:
        staging_path = Path(staging)
        for dataset, source in paths.items():
            target = staging_path / f"{dataset}.csv"
            try:
                target.hardlink_to(source)
            except OSError:
                shutil.copy2(source, target)
        return quality.validate_batch(
            staging_path, output, policy, manifest["batch_id"]
        )
