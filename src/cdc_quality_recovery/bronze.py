"""Convert successful ingestion CSV batches into idempotent Delta Bronze tables."""

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql.types import StringType, StructField, StructType

from . import batch_adapter, quality
from .spark_session import create_spark

ROOT = Path(__file__).resolve().parents[2]
DELTA_ROOT = ROOT / "data" / "bronze" / "delta"
PROCESSING_MANIFEST_ROOT = ROOT / "reports" / "bronze"
METADATA_COLUMNS = ("batch_id", "ingestion_time", "source_file")
PRIMARY_KEYS = {
    "patients": "patient_id",
    "clinics": "clinic_id",
    "appointments": "appointment_id",
    "visits": "visit_id",
    "billing": "bill_id",
    "payments": "payment_id",
}


def bronze_schema(dataset):
    """Return the explicit raw Bronze schema for one dataset."""
    if dataset not in quality.SCHEMAS:
        raise ValueError(f"Unsupported Bronze dataset: {dataset}")
    columns = quality.SCHEMAS[dataset] + list(METADATA_COLUMNS)
    return StructType([StructField(name, StringType(), True) for name in columns])


def _preflight(paths, batch_id):
    """Validate all six CSV headers and batch metadata before any Delta writes."""
    expected_names = set(batch_adapter.EXPECTED_DATASETS)
    if set(paths) != expected_names:
        missing = sorted(expected_names - set(paths))
        extra = sorted(set(paths) - expected_names)
        raise ValueError(f"Input datasets must be exactly the six expected names; missing={missing}, extra={extra}")

    result = {}
    for dataset in batch_adapter.EXPECTED_DATASETS:
        path = Path(paths[dataset])
        if not path.is_file():
            raise FileNotFoundError(f"Bronze CSV for {dataset} does not exist: {path}")
        expected_columns = quality.SCHEMAS[dataset] + list(METADATA_COLUMNS)
        with path.open("r", newline="", encoding="utf-8-sig") as handle:
            reader = csv.reader(handle)
            try:
                header = next(reader)
            except StopIteration as error:
                raise ValueError(f"Bronze CSV for {dataset} is empty: {path}") from error
            if header != expected_columns:
                raise ValueError(
                    f"Schema mismatch for {dataset}: expected {expected_columns}, got {header}"
                )
            row_count = 0
            for line_number, row in enumerate(reader, start=2):
                if len(row) != len(expected_columns):
                    raise ValueError(
                        f"Malformed CSV row for {dataset} at line {line_number}: "
                        f"expected {len(expected_columns)} fields, got {len(row)}"
                    )
                if row[len(quality.SCHEMAS[dataset])] != batch_id:
                    raise ValueError(
                        f"Batch ID mismatch in {dataset} at line {line_number}"
                    )
                row_count += 1
        result[dataset] = {"path": path, "row_count": row_count}
    return result


def _merge_dataset(spark, dataset, source_path, target_path, batch_id):
    """Merge a dataset with (business primary key, batch_id) as its key."""
    frame = (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .schema(bronze_schema(dataset))
        .csv(str(source_path))
    )
    target_path = str(target_path)
    primary_key = PRIMARY_KEYS[dataset]

    if not DeltaTable.isDeltaTable(spark, target_path):
        frame.write.format("delta").mode("errorifexists").save(target_path)
        return frame.count()

    target = DeltaTable.forPath(spark, target_path)
    condition = (
        f"target.`{primary_key}` = source.`{primary_key}` "
        "AND target.batch_id = source.batch_id"
    )
    assignments = {column: f"source.`{column}`" for column in frame.columns}
    (target.alias("target").merge(frame.alias("source"), condition)
     .whenMatchedUpdate(set=assignments)
     .whenNotMatchedInsert(values=assignments)
     .execute())
    return frame.count()


def process_batch(manifest, spark, root=ROOT, delta_root=None,
                  processing_manifest_root=None):
    """Preflight and process a validated ingestion manifest into Delta Bronze."""
    root = Path(root).resolve()
    delta_root = Path(delta_root) if delta_root is not None else root / "data/bronze/delta"
    processing_manifest_root = (
        Path(processing_manifest_root)
        if processing_manifest_root is not None
        else root / "reports/bronze"
    )
    resolved_paths = batch_adapter.resolve_bronze_paths(manifest, root)
    batch_id = manifest["batch_id"]
    if Path(batch_id).name != batch_id or batch_id in {".", ".."}:
        raise ValueError("Manifest batch_id is not safe for a processing manifest filename")

    # This entire phase completes before a table path is created or written.
    preflight = _preflight(resolved_paths, batch_id)
    datasets = []
    try:
        for dataset in batch_adapter.EXPECTED_DATASETS:
            output_path = delta_root / dataset
            count = _merge_dataset(
                spark, dataset, preflight[dataset]["path"], output_path, batch_id
            )
            datasets.append({
                "dataset": dataset,
                "batch_id": batch_id,
                "row_count": count,
                "schema": [field.name for field in bronze_schema(dataset).fields],
                "delta_path": output_path.resolve().relative_to(root).as_posix(),
                "status": "SUCCESS",
            })
    except Exception as error:
        failed = {
            "batch_id": batch_id,
            "status": "FAILED",
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "datasets": datasets,
            "error": str(error),
        }
        _write_processing_manifest(processing_manifest_root, batch_id, failed)
        raise

    result = {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "datasets": datasets,
    }
    _write_processing_manifest(processing_manifest_root, batch_id, result)
    return result


def _write_processing_manifest(directory, batch_id, manifest):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"bronze_{batch_id}.json"
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def process_latest_batch(spark=None, manifest_dir=None, root=ROOT,
                         delta_root=None, processing_manifest_root=None):
    """Process the latest successful ingestion batch; own Spark if not supplied."""
    _, manifest = batch_adapter.latest_successful_manifest(
        manifest_dir or batch_adapter.MANIFEST_DIR
    )
    owns_spark = spark is None
    session = spark or create_spark()
    try:
        return process_batch(
            manifest, session, root, delta_root, processing_manifest_root
        )
    finally:
        if owns_spark:
            session.stop()


if __name__ == "__main__":
    summary = process_latest_batch()
    print(json.dumps(summary, indent=2))
