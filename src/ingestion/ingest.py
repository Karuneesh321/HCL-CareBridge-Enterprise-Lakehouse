import argparse
import json
import hashlib
import shutil
import time
import uuid
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd


ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "ingestion_config.json"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def load_config():
    with CONFIG_PATH.open("r", encoding="utf-8") as file:
        return json.load(file)


def read_json(path, default):
    if path.exists():
        with path.open("r", encoding="utf-8") as file:
            return json.load(file)
    return default


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)

    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=4)

    temporary.replace(path)


def calculate_checksum(path):
    checksum = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(65536), b""):
            checksum.update(chunk)

    return checksum.hexdigest()


def read_source(path, file_format):
    if file_format == "csv":
        return pd.read_csv(path)

    if file_format == "json":
        return pd.read_json(path)

    raise ValueError(f"Unsupported format: {file_format}")


def ingest_dataset(dataset, config, batch_id, watermarks):

    name = dataset["name"]
    start_time = utc_now()

    source_path = ROOT / config["source_root"] / dataset["path"]
    bronze_root = ROOT / config["bronze_root"]

    old_watermark = watermarks.get(name)
    new_watermark = old_watermark

    report = {
        "batch_id": batch_id,
        "dataset": name,
        "source_file": source_path.relative_to(ROOT).as_posix(),
        "load_type": dataset["load_type"],
        "start_time": start_time,
        "status": "STARTED",
        "rows_read": 0,
        "rows_written": 0,
        "rows_skipped": 0,
        "checksum": None,
        "old_watermark": old_watermark,
        "new_watermark": old_watermark,
        "attempts": 0,
        "error": None
    }

    for attempt in range(1, config["max_retries"] + 1):

        report["attempts"] = attempt

        try:
            if not source_path.exists():
                raise FileNotFoundError(source_path)

            checksum = calculate_checksum(source_path)
            df = read_source(source_path, dataset["format"])

            report["checksum"] = checksum
            report["rows_read"] = len(df)

            primary_key = dataset["primary_key"]

            if primary_key not in df.columns:
                raise ValueError(
                    f"Missing required column: {primary_key}"
                )

            selected = df.copy()

            if dataset["load_type"] == "incremental":

                column = dataset["watermark_column"]

                if column not in df.columns:
                    raise ValueError(
                        f"Missing watermark column: {column}"
                    )

                timestamps = pd.to_datetime(
                    df[column], errors="coerce", utc=True
                )

                if timestamps.isna().any():
                    raise ValueError(
                        f"Invalid timestamps in {column}"
                    )

                if old_watermark:
                    selected = df.loc[
                        timestamps > pd.Timestamp(old_watermark)
                    ].copy()

                if not timestamps.empty:
                    candidate = timestamps.max()

                    if (
                        old_watermark is None
                        or candidate > pd.Timestamp(old_watermark)
                    ):
                        new_watermark = candidate.isoformat()

            ingest_date = start_time[:10]

            batch_path = (
                bronze_root
                / f"source={name}"
                / f"ingest_date={ingest_date}"
                / f"batch_id={batch_id}"
            )

            batch_path.mkdir(parents=True, exist_ok=True)

            # Preserve original source file
            raw_path = batch_path / f"original_{source_path.name}"
            shutil.copy2(source_path, raw_path)

            if calculate_checksum(raw_path) != checksum:
                raise ValueError("Source checksum mismatch")

            # Write extracted records with ingestion metadata
            selected["batch_id"] = batch_id
            selected["ingestion_time"] = start_time
            selected["source_file"] = source_path.name

            output_path = batch_path / f"{name}.csv"
            temporary = output_path.with_suffix(".tmp")

            selected.to_csv(temporary, index=False)
            temporary.replace(output_path)

            written_count = len(pd.read_csv(output_path))

            if written_count != len(selected):
                raise ValueError("Bronze record count mismatch")

            report.update({
                "status": "SUCCESS",
                "rows_written": written_count,
                "rows_skipped": len(df) - written_count,
                "new_watermark": new_watermark,
                "bronze_path": output_path.relative_to(ROOT).as_posix(),
                "end_time": utc_now(),
                "error": None
            })

            write_json(batch_path / "metadata.json", report)

            return report

        except Exception as error:

            report["error"] = str(error)

            if attempt < config["max_retries"]:
                time.sleep(config["retry_delay_seconds"])

    report["status"] = "FAILED"
    report["end_time"] = utc_now()
    report["new_watermark"] = old_watermark

    return report


def run_ingestion(source_root=None):

    config = load_config()

    if source_root is not None:
        config["source_root"] = source_root

        config["datasets"] = [
            dataset for dataset in config["datasets"]
            if dataset["load_type"] == "incremental"
        ]

    metadata_root = ROOT / config["metadata_root"]
    watermark_path = metadata_root / "watermarks.json"

    watermarks = read_json(watermark_path, {})

    batch_id = uuid.uuid4().hex
    start_time = utc_now()
    reports = []

    print("\nCAREBRIDGE INGESTION PIPELINE")
    print(f"Batch ID: {batch_id}")
    print("-" * 65)

    for dataset in config["datasets"]:

        report = ingest_dataset(
            dataset, config, batch_id, watermarks
        )

        reports.append(report)

        print(
            f"{report['dataset']:15} | "
            f"{report['status']:8} | "
            f"Read: {report['rows_read']:6} | "
            f"Written: {report['rows_written']:6}"
        )

    success = all(
        report["status"] == "SUCCESS"
        for report in reports
    )

    summary = {
        "batch_id": batch_id,
        "start_time": start_time,
        "end_time": utc_now(),
        "status": "SUCCESS" if success else "FAILED",
        "total_datasets": len(reports),
        "successful_datasets": sum(
            r["status"] == "SUCCESS" for r in reports
        ),
        "failed_datasets": sum(
            r["status"] == "FAILED" for r in reports
        ),
        "total_rows_read": sum(
            r["rows_read"] for r in reports
        ),
        "total_rows_written": sum(
            r["rows_written"] for r in reports
        ),
        "datasets": reports
    }

    write_json(
        metadata_root / f"batch_{batch_id}.json",
        summary
    )

    # Advance watermarks only after the entire batch succeeds
    if success:
        for report in reports:
            if report["new_watermark"] is not None:
                watermarks[report["dataset"]] = (
                    report["new_watermark"]
                )

        write_json(watermark_path, watermarks)

    print("-" * 65)
    print(f"Pipeline status: {summary['status']}")
    print(f"Total rows read: {summary['total_rows_read']:,}")
    print(f"Total rows written: {summary['total_rows_written']:,}")

    return summary


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--source-root",
        default=None,
        help="Optional incremental source folder"
    )

    args = parser.parse_args()

    result = run_ingestion(args.source_root)

    if result["status"] != "SUCCESS":
        raise SystemExit(1)
