import csv
import json
from pathlib import Path

import pytest

from src.cdc_quality_recovery import batch_adapter
from src.cdc_quality_recovery.quality import SCHEMAS


def make_batch(tmp_path):
    batch_id = "BATCH-123"
    datasets = []
    for name, fields in SCHEMAS.items():
        relative = f"data/bronze/{name}.csv"
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as file:
            csv.writer(file).writerow(fields)
        datasets.append({
            "dataset": name,
            "batch_id": batch_id,
            "status": "SUCCESS",
            "bronze_path": relative,
        })
    return {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "start_time": "2026-12-29T10:00:00+00:00",
        "datasets": datasets,
    }


def write_manifest(directory, manifest, name="batch_BATCH-123.json"):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


def test_missing_datasets_rejected(tmp_path):
    manifest = make_batch(tmp_path)
    manifest["datasets"].pop()
    with pytest.raises(ValueError, match="missing datasets"):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)


def test_failed_batch_rejected(tmp_path):
    manifest = make_batch(tmp_path)
    manifest["status"] = "FAILED"
    with pytest.raises(ValueError, match="status must be SUCCESS"):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)


@pytest.mark.parametrize("bad_path", ["../outside.csv", "/tmp/patients.csv"])
def test_invalid_paths_rejected(tmp_path, bad_path):
    manifest = make_batch(tmp_path)
    manifest["datasets"][0]["bronze_path"] = bad_path
    with pytest.raises(ValueError, match="Unsafe Bronze path"):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)


def test_mismatched_dataset_batch_id_rejected(tmp_path):
    manifest = make_batch(tmp_path)
    manifest["datasets"][0]["batch_id"] = "OTHER"
    with pytest.raises(ValueError, match="batch_id does not match"):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)


def test_success_stages_six_paths_and_preserves_batch_id(tmp_path, monkeypatch):
    manifest = make_batch(tmp_path)
    manifest_dir = tmp_path / "reports" / "ingestion"
    write_manifest(manifest_dir, manifest)
    observed = {}

    def validator(source, output, policy, batch_id):
        source = __import__("pathlib").Path(source)
        observed.update(
            files=sorted(path.name for path in source.iterdir()),
            batch_id=batch_id,
            policy=policy,
            output=output,
        )
        return {"batch_id": batch_id, "gold_allowed": True}

    monkeypatch.setattr(batch_adapter.quality, "validate_batch", validator)
    output = tmp_path / "quality-output"
    result = batch_adapter.validate_latest_batch(
        output, {"policy": True}, manifest_dir, tmp_path
    )

    assert result["batch_id"] == manifest["batch_id"]
    assert len(observed["files"]) == 6
    assert observed["files"] == sorted(f"{name}.csv" for name in SCHEMAS)
    assert observed["policy"] == {"policy": True}
    assert not list(tmp_path.glob("carebridge-quality-*"))


def test_latest_successful_manifest_selected(tmp_path):
    manifest_dir = tmp_path / "manifests"
    older = make_batch(tmp_path)
    newer = dict(older, batch_id="BATCH-NEW", start_time="2026-12-30T00:00:00Z")
    write_manifest(manifest_dir, older, "batch_old.json")
    write_manifest(manifest_dir, newer, "batch_new.json")
    path, selected = batch_adapter.latest_successful_manifest(manifest_dir)
    assert path.name == "batch_new.json"
    assert selected["batch_id"] == "BATCH-NEW"


def test_manifest_selection_normalizes_timezone_offsets(tmp_path):
    manifest_dir = tmp_path / "manifests"
    first = make_batch(tmp_path)
    # 11:00 UTC is later than 10:30 UTC, despite its lexical representation.
    first["start_time"] = "2026-12-29T12:00:00+02:00"
    second = dict(first, batch_id="BATCH-LATER", start_time="2026-12-29T10:30:00Z")
    write_manifest(manifest_dir, first, "batch_a.json")
    write_manifest(manifest_dir, second, "batch_b.json")
    _, selected = batch_adapter.latest_successful_manifest(manifest_dir)
    assert selected["batch_id"] == "BATCH-LATER"


@pytest.mark.parametrize("timestamp", [None, "", "not-a-time", "2026-12-29T10:00:00"])
def test_invalid_success_timestamp_is_rejected(tmp_path, timestamp):
    manifest_dir = tmp_path / "manifests"
    manifest = make_batch(tmp_path)
    manifest["start_time"] = timestamp
    write_manifest(manifest_dir, manifest)
    with pytest.raises(ValueError, match="Malformed successful.*start_time"):
        batch_adapter.latest_successful_manifest(manifest_dir)


def test_tied_timestamp_uses_batch_id_then_filename(tmp_path):
    manifest_dir = tmp_path / "manifests"
    first = make_batch(tmp_path)
    second = dict(first, batch_id="Z-BATCH")
    write_manifest(manifest_dir, first, "batch_z.json")
    write_manifest(manifest_dir, second, "batch_a.json")
    _, selected = batch_adapter.latest_successful_manifest(manifest_dir)
    assert selected["batch_id"] == "Z-BATCH"


def test_malformed_failed_and_unrelated_manifest_are_ignored(tmp_path):
    manifest_dir = tmp_path / "manifests"
    manifest_dir.mkdir()
    (manifest_dir / "broken.json").write_text("{broken", encoding="utf-8")
    (manifest_dir / "failed.json").write_text(
        json.dumps({"status": "FAILED", "start_time": "bad"}), encoding="utf-8"
    )
    valid = make_batch(tmp_path)
    write_manifest(manifest_dir, valid, "batch_valid.json")
    _, selected = batch_adapter.latest_successful_manifest(manifest_dir)
    assert selected["batch_id"] == valid["batch_id"]


def test_malformed_success_manifest_is_reported(tmp_path):
    manifest_dir = tmp_path / "manifests"
    valid = make_batch(tmp_path)
    malformed = dict(valid, batch_id="BAD", datasets=[None])
    write_manifest(manifest_dir, valid, "batch_valid.json")
    write_manifest(manifest_dir, malformed, "batch_malformed.json")
    with pytest.raises(ValueError, match=r"batch_malformed.json.*datasets\[0\]"):
        batch_adapter.latest_successful_manifest(manifest_dir)


def test_unknown_and_duplicate_datasets_rejected(tmp_path):
    manifest = make_batch(tmp_path)
    manifest["datasets"].append(dict(manifest["datasets"][0], dataset="unknown"))
    with pytest.raises(ValueError, match="unknown dataset"):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)
    manifest = make_batch(tmp_path)
    manifest["datasets"].append(dict(manifest["datasets"][0]))
    with pytest.raises(ValueError, match="duplicate dataset"):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)


@pytest.mark.parametrize("datasets", [None, [None], ["patients"]])
def test_malformed_dataset_entries_raise_value_error(tmp_path, datasets):
    manifest = make_batch(tmp_path)
    manifest["datasets"] = datasets
    with pytest.raises(ValueError):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)


def test_missing_dataset_report_field_is_actionable(tmp_path):
    manifest = make_batch(tmp_path)
    del manifest["datasets"][0]["bronze_path"]
    with pytest.raises(ValueError, match="missing required field: bronze_path"):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)


def test_symlink_escape_rejected(tmp_path):
    manifest = make_batch(tmp_path)
    outside = tmp_path.parent / f"{tmp_path.name}-outside.csv"
    outside.write_text("outside", encoding="utf-8")
    link = tmp_path / "data" / "bronze" / "patients.csv"
    link.unlink()
    link.symlink_to(outside)
    with pytest.raises(ValueError, match="escapes repository"):
        batch_adapter.resolve_bronze_paths(manifest, tmp_path)


def test_in_repository_symlink_is_allowed(tmp_path):
    manifest = make_batch(tmp_path)
    original = tmp_path / "data" / "bronze" / "patients.csv"
    target = tmp_path / "data" / "bronze" / "patients-real.csv"
    original.rename(target)
    original.symlink_to(target.name)
    assert batch_adapter.resolve_bronze_paths(manifest, tmp_path)["patients"] == target


def test_staging_is_cleaned_when_validator_raises(tmp_path, monkeypatch):
    manifest = make_batch(tmp_path)
    manifest_dir = tmp_path / "manifests"
    write_manifest(manifest_dir, manifest)
    observed = {}

    def fail(source, output, policy, batch_id):
        observed["staging"] = Path(source)
        raise RuntimeError("validator failure")

    monkeypatch.setattr(batch_adapter.quality, "validate_batch", fail)
    with pytest.raises(RuntimeError, match="validator failure"):
        batch_adapter.validate_latest_batch(tmp_path / "out", {}, manifest_dir, tmp_path)
    assert not observed["staging"].exists()


def test_copy_fallback_does_not_share_bronze_inode(tmp_path, monkeypatch):
    manifest = make_batch(tmp_path)
    manifest_dir = tmp_path / "manifests"
    write_manifest(manifest_dir, manifest)
    source = tmp_path / manifest["datasets"][0]["bronze_path"]
    observed = {}

    def deny_hardlinks(self, target):
        raise OSError("hard links unavailable")

    def inspect(source_dir, output, policy, batch_id):
        staged = Path(source_dir) / "patients.csv"
        observed["same_inode"] = staged.stat().st_ino == source.stat().st_ino
        return {"batch_id": batch_id}

    monkeypatch.setattr(Path, "hardlink_to", deny_hardlinks)
    monkeypatch.setattr(batch_adapter.quality, "validate_batch", inspect)
    batch_adapter.validate_latest_batch(tmp_path / "out", {}, manifest_dir, tmp_path)
    assert observed["same_inode"] is False


def test_quality_artifacts_keep_ingestion_batch_id(tmp_path):
    manifest = make_batch(tmp_path)
    manifest_dir = tmp_path / "manifests"
    write_manifest(manifest_dir, manifest)
    rows = {
        "patients": ["P1", "Synthetic Patient", "1990-01-01", "Bengaluru", "2025-01-01", "HMS", "2026-01-01 10:00:00"],
        "clinics": ["C1", "Test Clinic", "Bengaluru", "South", "1"],
        "appointments": ["A1", "P1", "C1", "2026-01-02 10:00:00", "COMPLETED", "APP", "2026-01-02 11:00:00"],
        "visits": ["V1", "A1", "P1", "C1", "2026-01-02 10:30:00", "CONSULTATION", "COMPLETED"],
        "billing": ["B1", "V1", "2026-01-02", "1000", "100", "900", "ISSUED", "2026-01-02 12:00:00"],
        "payments": ["PY1", "B1", "2026-01-02 13:00:00", "900", "SUCCESS", "REF1"],
    }
    for name, row in rows.items():
        with (tmp_path / manifest["datasets"][list(SCHEMAS).index(name)]["bronze_path"]).open("a", newline="", encoding="utf-8") as file:
            csv.writer(file).writerow(row)
    policy = {
        "patients": {"source_system": ["HMS"]},
        "clinics": {"active_flag": ["0", "1"]},
        "appointments": {"appointment_status": ["COMPLETED"], "booking_channel": ["APP"]},
        "visits": {"visit_type": ["CONSULTATION"], "visit_status": ["COMPLETED"]},
        "billing": {"bill_status": ["ISSUED"]},
        "payments": {"payment_status": ["SUCCESS"]},
    }
    output = tmp_path / "quality"
    summary = batch_adapter.validate_latest_batch(output, policy, manifest_dir, tmp_path)
    persisted = json.loads((output / "quality_summary.json").read_text(encoding="utf-8"))
    quarantine = [json.loads(line) for line in (output / "quarantine.jsonl").read_text().splitlines()]
    assert summary["batch_id"] == manifest["batch_id"]
    assert persisted["batch_id"] == manifest["batch_id"]
    assert all(item["batch_id"] == manifest["batch_id"] for item in quarantine)
