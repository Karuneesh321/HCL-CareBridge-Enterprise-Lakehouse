"""Transform validated Delta Bronze batches into Silver Delta tables.

Reuses existing data quality validation (``quality.py``), CDC/SCD Type 2
processing (``cdc.py``), atomic manifest/checkpoint recovery (``recovery.py``),
and dataset contracts from ``batch_adapter.py`` and ``bronze.py``.
"""

import csv
import hashlib
import json
import re
import shutil
import tempfile
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from . import batch_adapter, bronze, cdc, quality, recovery
from .spark_session import create_spark

ROOT = Path(__file__).resolve().parents[2]
BRONZE_MANIFEST_DIR = bronze.PROCESSING_MANIFEST_ROOT
SILVER_DELTA_ROOT = ROOT / "data" / "silver" / "delta"
SILVER_MANIFEST_ROOT = ROOT / "reports" / "silver"
QUALITY_REPORT_ROOT = ROOT / "reports" / "quality"
QUARANTINE_ROOT = ROOT / "data" / "quarantine"
CHECKPOINT_ROOT = ROOT / "reports" / "pipeline_runs" / "silver_cdc_checkpoints"
POLICY_PATH = ROOT / "config" / "cdc_quality_policy.json"
LINEAGE_COLUMNS = (*bronze.METADATA_COLUMNS, "silver_processed_at")


def load_policy(policy_path=POLICY_PATH):
    """Load the categorical data quality policy JSON."""
    path = Path(policy_path)
    return json.loads(path.read_text(encoding="utf-8"))


def _safe_batch_filename_id(batch_id):
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("Manifest batch_id must be a non-empty string")
    if Path(batch_id).name != batch_id or batch_id in {".", ".."}:
        raise ValueError("Manifest batch_id is not safe for a processing manifest filename")
    return batch_id


def _checkpoint_batch_id(batch_id, dataset, events=None):
    """Build a recovery.run_cdc_batch-safe identifier without collisions."""
    sanitized = re.sub(r"[^A-Za-z0-9_-]", "_", batch_id)
    if events is not None:
        events_hash = hashlib.sha256(
            json.dumps(events, sort_keys=True).encode("utf-8")
        ).hexdigest()[:8]
        if sanitized == batch_id:
            return f"{batch_id}_{dataset}_{events_hash}"
        id_hash = hashlib.sha256(batch_id.encode("utf-8")).hexdigest()[:8]
        return f"{sanitized}_{id_hash}_{dataset}_{events_hash}"
    if sanitized == batch_id:
        return f"{batch_id}_{dataset}"
    digest = hashlib.sha256(batch_id.encode("utf-8")).hexdigest()[:8]
    return f"{sanitized}_{digest}_{dataset}"


def _format_path(path, root):
    resolved = Path(path).resolve()
    root_resolved = Path(root).resolve()
    if resolved.is_relative_to(root_resolved):
        return resolved.relative_to(root_resolved).as_posix()
    return str(resolved)


def _read_json(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"Invalid Bronze manifest {path}: {error}") from error


def _validate_bronze_manifest(manifest):
    if not isinstance(manifest, dict) or manifest.get("status") != "SUCCESS":
        raise ValueError("Bronze processing manifest status must be SUCCESS")
    batch_id = _safe_batch_filename_id(manifest.get("batch_id"))
    reports = manifest.get("datasets")
    if not isinstance(reports, list):
        raise ValueError("Bronze manifest datasets must be a list")

    by_name = {}
    for index, report in enumerate(reports):
        if not isinstance(report, dict):
            raise ValueError(f"datasets[{index}] must be an object")
        name = report.get("dataset")
        if not isinstance(name, str) or not name:
            raise ValueError(f"datasets[{index}].dataset must be a non-empty string")
        if name not in batch_adapter.EXPECTED_DATASETS:
            raise ValueError(f"Unknown dataset name in Bronze manifest: {name}")
        if name in by_name:
            raise ValueError(f"Duplicate dataset report in Bronze manifest: {name}")
        for field in ("batch_id", "status", "delta_path"):
            if field not in report:
                raise ValueError(f"Bronze dataset {name} missing required field: {field}")
        if report.get("status") != "SUCCESS":
            raise ValueError(f"Dataset {name} Bronze status must be SUCCESS")
        if report.get("batch_id") != batch_id:
            raise ValueError(f"Dataset {name} batch_id does not match Bronze manifest")
        by_name[name] = report

    missing = set(batch_adapter.EXPECTED_DATASETS) - set(by_name)
    if missing:
        raise ValueError(f"Bronze manifest missing datasets: {', '.join(sorted(missing))}")
    return by_name


def latest_successful_bronze_manifest(manifest_dir=BRONZE_MANIFEST_DIR):
    """Return the newest valid successful Bronze manifest by UTC finished_at."""
    paths = sorted(Path(manifest_dir).glob("bronze_*.json"))
    if not paths:
        raise FileNotFoundError(f"No Bronze processing manifests in {manifest_dir}")

    successful = []
    invalid_successes = []
    for path in paths:
        try:
            manifest = _read_json(path)
        except ValueError:
            continue
        if not isinstance(manifest, dict) or manifest.get("status") != "SUCCESS":
            continue
        try:
            _validate_bronze_manifest(manifest)
            raw_timestamp = manifest.get("finished_at")
            if not isinstance(raw_timestamp, str) or not raw_timestamp.strip():
                raise ValueError("finished_at is missing or empty")
            timestamp = datetime.fromisoformat(raw_timestamp.replace("Z", "+00:00"))
            if timestamp.tzinfo is None or timestamp.utcoffset() is None:
                raise ValueError("finished_at must include a timezone")
            timestamp = timestamp.astimezone(timezone.utc)
            successful.append((timestamp, manifest["batch_id"], path.name, path, manifest))
        except (ValueError, TypeError) as error:
            invalid_successes.append(f"{path.name}: {error}")

    if invalid_successes:
        raise ValueError(
            "Malformed successful Bronze manifest(s): " + "; ".join(invalid_successes)
        )
    if not successful:
        raise ValueError("No successful Bronze processing manifest found")

    _, _, _, path, manifest = max(successful, key=lambda item: item[:3])
    return path, manifest


def _resolve_delta_paths(manifest, root):
    by_name = _validate_bronze_manifest(manifest)
    root = Path(root).resolve()
    resolved = {}
    for name in batch_adapter.EXPECTED_DATASETS:
        raw_path = by_name[name].get("delta_path")
        if not raw_path or not isinstance(raw_path, str):
            raise ValueError(f"Dataset {name} has no valid delta_path")
        relative = Path(raw_path)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError(f"Unsafe Bronze Delta path for {name}: {raw_path}")
        path = (root / relative).resolve()
        if not path.is_relative_to(root):
            raise ValueError(f"Bronze Delta path escapes repository for {name}: {raw_path}")
        if not path.is_dir():
            raise ValueError(f"Missing Bronze Delta table for {name}: {raw_path}")
        resolved[name] = path
    return by_name, resolved


def _preflight(spark, delta_paths, by_name, batch_id):
    """Validate all six Bronze Delta tables and batch counts before writing."""
    result = {}
    for dataset in batch_adapter.EXPECTED_DATASETS:
        path = delta_paths[dataset]
        if not DeltaTable.isDeltaTable(spark, str(path)):
            raise ValueError(f"Path is not a Delta table for {dataset}: {path}")
        frame = spark.read.format("delta").load(str(path))
        expected_columns = quality.SCHEMAS[dataset] + list(bronze.METADATA_COLUMNS)
        missing_columns = [col for col in expected_columns if col not in frame.columns]
        if missing_columns:
            raise ValueError(
                f"Bronze Delta schema mismatch for {dataset}: missing {missing_columns}"
            )
        batch_frame = frame.filter(F.col("batch_id") == batch_id)
        row_count = batch_frame.count()
        expected_count = by_name[dataset].get("row_count")
        if expected_count is not None and row_count != expected_count:
            raise ValueError(
                f"Bronze row count mismatch for {dataset} batch {batch_id}: "
                f"manifest={expected_count}, delta={row_count}"
            )
        result[dataset] = {
            "path": path,
            "row_count": row_count,
        }
    return result


def _export_batch_to_csv(spark, delta_path, dataset, batch_id, destination):
    """Export one dataset's Bronze Delta batch slice as a clean UTF-8 CSV."""
    fields = quality.SCHEMAS[dataset]
    csv_path = Path(destination) / f"{dataset}.csv"
    frame = (
        spark.read.format("delta")
        .load(str(delta_path))
        .filter(F.col("batch_id") == batch_id)
        .select(*fields)
    )
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(fields)
        for row in frame.toLocalIterator():
            writer.writerow(["" if value is None else str(value) for value in row])
    return csv_path


def _read_validated_rows(csv_path, fields):
    with Path(csv_path).open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        return [{field: (row.get(field) or "") for field in fields} for row in reader]


def _values_equal(field, incoming, current):
    """Compare field values, normalizing decimals for financial fields."""
    if incoming == current:
        return True
    if field in quality.MONEY_FIELDS:
        try:
            return Decimal(incoming) == Decimal(current)
        except (InvalidOperation, ValueError, TypeError):
            return False
    return False


def _build_scd2_events(spark, dataset, validated_csv, target_path, policy):
    """Compute INSERT/UPDATE CDC events between validated rows and current SCD2 state."""
    fields = quality.SCHEMAS[dataset]
    pk = fields[0]
    incoming_rows = _read_validated_rows(validated_csv, fields)
    if not incoming_rows:
        return []

    table_df = spark.read.format("delta").load(str(target_path))
    current_rows = {}
    for row in table_df.filter(F.col("current_flag")).select(
        *fields, "source_sequence", "is_deleted"
    ).toLocalIterator():
        data = {field: "" if row[field] is None else str(row[field]) for field in fields}
        current_rows[data[pk]] = {
            "data": data,
            "source_sequence": int(row["source_sequence"]),
            "is_deleted": bool(row["is_deleted"]),
        }

    events = []
    for row in incoming_rows:
        normalized = dict(row)
        for field in policy.get(dataset, {}):
            normalized[field] = normalized[field].strip().upper()
        key = normalized[pk]
        existing = current_rows.get(key)
        if existing is None or existing["is_deleted"]:
            next_sequence = 1 if existing is None else existing["source_sequence"] + 1
            events.append({
                "entity": dataset,
                "business_key": key,
                "operation": "INSERT",
                "source_sequence": next_sequence,
                "event_timestamp": normalized["updated_at"],
                "payload": normalized,
            })
            continue

        current_data = existing["data"]
        changed = any(
            not _values_equal(field, normalized[field], current_data[field])
            for field in fields
            if field != "updated_at"
        )
        if changed:
            events.append({
                "entity": dataset,
                "business_key": key,
                "operation": "UPDATE",
                "source_sequence": existing["source_sequence"] + 1,
                "event_timestamp": normalized["updated_at"],
                "payload": normalized,
            })
    return events


def _write_scd2_dataset(
    spark, dataset, validated_csv, output_path, policy, accepted_keys,
    batch_id, checkpoint_dir, root=ROOT
):
    """Initialize or incrementally sync an SCD Type 2 Silver Delta table."""
    target_path = str(output_path)
    if not DeltaTable.isDeltaTable(spark, target_path):
        cdc.initialize_snapshot(spark, dataset, str(validated_csv), target_path)
        current_count = cdc.current_view(spark, target_path).count()
        history_count = spark.read.format("delta").load(target_path).count()
        return {
            "scd_type": "SCD2",
            "silver_row_count": current_count,
            "history_row_count": history_count,
            "cdc_status": "INITIALIZED",
            "cdc_applied": 0,
            "cdc_duplicates": 0,
            "cdc_checkpoint_path": None,
        }

    events = _build_scd2_events(spark, dataset, validated_csv, target_path, policy)
    if not events:
        current_count = cdc.current_view(spark, target_path).count()
        history_count = spark.read.format("delta").load(target_path).count()
        return {
            "scd_type": "SCD2",
            "silver_row_count": current_count,
            "history_row_count": history_count,
            "cdc_status": "NO_CHANGES",
            "cdc_applied": 0,
            "cdc_duplicates": 0,
            "cdc_checkpoint_path": None,
        }

    checkpoint_id = _checkpoint_batch_id(batch_id, dataset, events)
    checkpoint_file = Path(checkpoint_dir) / f"{checkpoint_id}.json"
    cdc_manifest = recovery.run_cdc_batch(
        spark,
        events,
        {dataset: target_path},
        policy,
        accepted_keys,
        checkpoint_id,
        checkpoint_dir,
    )
    if cdc_manifest["status"] != "SUCCESS":
        raise RuntimeError(
            f"Silver CDC batch failed for {dataset} "
            f"(checkpoint={checkpoint_file}): {cdc_manifest.get('error')}"
        )

    current_count = cdc.current_view(spark, target_path).count()
    history_count = spark.read.format("delta").load(target_path).count()
    return {
        "scd_type": "SCD2",
        "silver_row_count": current_count,
        "history_row_count": history_count,
        "cdc_status": "SUCCESS",
        "cdc_applied": cdc_manifest["applied"],
        "cdc_duplicates": cdc_manifest["duplicates"],
        "cdc_checkpoint_path": _format_path(checkpoint_file, root),
    }


def _write_type1_dataset(
    spark, dataset, validated_csv, bronze_delta_path, output_path,
    batch_id, processed_at
):
    """Merge validated rows into a latest-state Silver Delta table with lineage."""
    fields = quality.SCHEMAS[dataset]
    pk = fields[0]
    schema = StructType([StructField(name, StringType(), True) for name in fields])
    validated_df = (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .schema(schema)
        .csv(str(validated_csv))
    )

    lineage_df = (
        spark.read.format("delta")
        .load(str(bronze_delta_path))
        .filter(F.col("batch_id") == batch_id)
        .select(pk, *bronze.METADATA_COLUMNS)
        .dropDuplicates([pk])
    )

    silver_df = (
        validated_df.join(lineage_df, on=pk, how="inner")
        .withColumn("silver_processed_at", F.lit(processed_at))
        .select(*fields, *LINEAGE_COLUMNS)
    )

    target_path = str(output_path)
    if not DeltaTable.isDeltaTable(spark, target_path):
        silver_df.write.format("delta").mode("errorifexists").save(target_path)
    else:
        target = DeltaTable.forPath(spark, target_path)
        condition = f"target.`{pk}` = source.`{pk}`"
        assignments = {col: f"source.`{col}`" for col in silver_df.columns}
        compare_fields = [col for col in fields if col != pk and col != "updated_at"]
        data_changed = " OR ".join(
            f"NOT (target.`{col}` <=> source.`{col}`)" for col in compare_fields
        )
        if "updated_at" in fields:
            update_condition = (
                f"to_timestamp(source.updated_at) >= to_timestamp(target.updated_at) "
                f"AND ({data_changed})"
            )
        else:
            update_condition = data_changed
        (
            target.alias("target")
            .merge(silver_df.alias("source"), condition)
            .whenMatchedUpdate(condition=update_condition, set=assignments)
            .whenNotMatchedInsert(values=assignments)
            .execute()
        )

    count = spark.read.format("delta").load(target_path).count()
    return {
        "scd_type": "TYPE1",
        "silver_row_count": count,
        "history_row_count": count,
        "cdc_status": "NOT_APPLICABLE",
        "cdc_applied": 0,
        "cdc_duplicates": 0,
        "cdc_checkpoint_path": None,
    }


def _load_silver_parent_keys(spark, silver_delta_root):
    """Load existing accepted primary keys from Silver Delta parent tables."""
    parent_keys = {}
    for dataset, fields in quality.SCHEMAS.items():
        table_path = Path(silver_delta_root) / dataset
        if not DeltaTable.isDeltaTable(spark, str(table_path)):
            continue
        pk = fields[0]
        if dataset in cdc.SUPPORTED_ENTITIES:
            frame = cdc.current_view(spark, str(table_path))
        else:
            frame = spark.read.format("delta").load(str(table_path))
        parent_keys[dataset] = {
            row[pk] for row in frame.select(pk).distinct().toLocalIterator() if row[pk]
        }
    return parent_keys


def _load_accepted_keys(validated_dir):
    accepted_keys = {}
    for dataset, fields in quality.SCHEMAS.items():
        pk = fields[0]
        csv_path = Path(validated_dir) / f"{dataset}_validated.csv"
        with csv_path.open("r", newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            accepted_keys[dataset] = {row[pk] for row in reader if row.get(pk)}
    return accepted_keys


def _write_manifest(directory, batch_id, manifest):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"silver_{batch_id}.json"
    recovery.save_manifest(path, manifest)
    return path


def process_batch(
    bronze_manifest,
    spark,
    root=ROOT,
    silver_delta_root=None,
    silver_manifest_root=None,
    quality_report_root=None,
    quarantine_root=None,
    checkpoint_dir=None,
    policy=None,
):
    """Validate and process a successful Bronze Delta manifest into Silver Delta."""
    root = Path(root).resolve()
    silver_delta_root = (
        Path(silver_delta_root) if silver_delta_root is not None else root / "data/silver/delta"
    )
    silver_manifest_root = (
        Path(silver_manifest_root)
        if silver_manifest_root is not None
        else root / "reports/silver"
    )
    quality_report_root = (
        Path(quality_report_root)
        if quality_report_root is not None
        else root / "reports/quality"
    )
    quarantine_root = (
        Path(quarantine_root) if quarantine_root is not None else root / "data/quarantine"
    )
    checkpoint_dir = (
        Path(checkpoint_dir)
        if checkpoint_dir is not None
        else root / "reports/pipeline_runs/silver_cdc_checkpoints"
    )
    active_policy = load_policy() if policy is None else policy

    by_name, delta_paths = _resolve_delta_paths(bronze_manifest, root)
    batch_id = bronze_manifest["batch_id"]

    # Entire preflight phase completes before staging, quality reports, or Silver writes.
    preflight = _preflight(spark, delta_paths, by_name, batch_id)
    processed_at = recovery.utc_now()
    datasets = []
    quality_gate = "UNKNOWN"
    quality_summary_path = None
    quarantine_path = None

    try:
        existing_parent_keys = _load_silver_parent_keys(spark, silver_delta_root)
        with tempfile.TemporaryDirectory(prefix="carebridge-silver-") as staging:
            staging_path = Path(staging)
            bronze_csv_dir = staging_path / "bronze_csv"
            validated_dir = staging_path / "validated"
            bronze_csv_dir.mkdir()
            validated_dir.mkdir()

            for dataset in batch_adapter.EXPECTED_DATASETS:
                _export_batch_to_csv(
                    spark, preflight[dataset]["path"], dataset, batch_id, bronze_csv_dir
                )

            quality_summary = quality.validate_batch(
                bronze_csv_dir,
                validated_dir,
                active_policy,
                batch_id,
                seed_accepted_keys=existing_parent_keys,
            )
            quality_gate = "PASS" if quality_summary["gold_allowed"] else "BLOCK"
            scorecards = {item["dataset"]: item for item in quality_summary["datasets"]}

            quality_dir = quality_report_root / batch_id
            quality_dir.mkdir(parents=True, exist_ok=True)
            quality_summary_path = quality_dir / "quality_summary.json"
            shutil.copy2(validated_dir / "quality_summary.json", quality_summary_path)

            quarantine_dir = quarantine_root / batch_id
            quarantine_dir.mkdir(parents=True, exist_ok=True)
            quarantine_path = quarantine_dir / "quarantine.jsonl"
            shutil.copy2(validated_dir / "quarantine.jsonl", quarantine_path)

            batch_accepted_keys = _load_accepted_keys(validated_dir)
            accepted_keys = {
                dataset: existing_parent_keys.get(dataset, set())
                | batch_accepted_keys.get(dataset, set())
                for dataset in batch_adapter.EXPECTED_DATASETS
            }

            for dataset in batch_adapter.EXPECTED_DATASETS:
                output_path = silver_delta_root / dataset
                validated_csv = validated_dir / f"{dataset}_validated.csv"
                card = scorecards[dataset]

                if dataset in cdc.SUPPORTED_ENTITIES:
                    metrics = _write_scd2_dataset(
                        spark,
                        dataset,
                        validated_csv,
                        output_path,
                        active_policy,
                        accepted_keys,
                        batch_id,
                        checkpoint_dir,
                        root=root,
                    )
                else:
                    metrics = _write_type1_dataset(
                        spark,
                        dataset,
                        validated_csv,
                        preflight[dataset]["path"],
                        output_path,
                        batch_id,
                        processed_at,
                    )

                datasets.append({
                    "dataset": dataset,
                    "batch_id": batch_id,
                    "source_row_count": preflight[dataset]["row_count"],
                    "accepted_count": card["accepted"],
                    "rejected_count": card["rejected"],
                    "duplicate_count": card["duplicates"],
                    "critical_count": card["critical"],
                    "quality_gate": card["quality_gate"],
                    **metrics,
                    "delta_path": _format_path(output_path, root),
                    "status": "SUCCESS",
                })
    except Exception as error:
        failed = {
            "batch_id": batch_id,
            "status": "FAILED",
            "quality_gate": quality_gate,
            "gold_allowed": False,
            "quality_summary_path": (
                _format_path(quality_summary_path, root)
                if quality_summary_path is not None else None
            ),
            "quarantine_path": (
                _format_path(quarantine_path, root)
                if quarantine_path is not None else None
            ),
            "finished_at": recovery.utc_now(),
            "datasets": datasets,
            "error": str(error),
        }
        _write_manifest(silver_manifest_root, batch_id, failed)
        raise

    result = {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "quality_gate": quality_gate,
        "gold_allowed": quality_summary["gold_allowed"],
        "quality_summary_path": _format_path(quality_summary_path, root),
        "quarantine_path": _format_path(quarantine_path, root),
        "finished_at": recovery.utc_now(),
        "datasets": datasets,
    }
    _write_manifest(silver_manifest_root, batch_id, result)
    return result


def process_latest_batch(
    spark=None,
    bronze_manifest_dir=None,
    root=ROOT,
    silver_delta_root=None,
    silver_manifest_root=None,
    quality_report_root=None,
    quarantine_root=None,
    checkpoint_dir=None,
    policy=None,
):
    """Process the latest successful Bronze Delta batch into Silver Delta."""
    _, manifest = latest_successful_bronze_manifest(
        bronze_manifest_dir or BRONZE_MANIFEST_DIR
    )
    owns_spark = spark is None
    session = spark or create_spark()
    try:
        return process_batch(
            manifest,
            session,
            root=root,
            silver_delta_root=silver_delta_root,
            silver_manifest_root=silver_manifest_root,
            quality_report_root=quality_report_root,
            quarantine_root=quarantine_root,
            checkpoint_dir=checkpoint_dir,
            policy=policy,
        )
    finally:
        if owns_spark:
            session.stop()


if __name__ == "__main__":
    summary = process_latest_batch()
    print(json.dumps(summary, indent=2))
