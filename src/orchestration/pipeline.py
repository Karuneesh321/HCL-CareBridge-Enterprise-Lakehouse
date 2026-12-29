"""End-to-end CareBridge lakehouse pipeline orchestration.

Sequence:
  Ingestion (optional) -> Bronze Delta -> Silver Delta (quality + CDC/SCD2)
  -> Gold staging + reconciliation + publication gate -> Gold Delta
  -> MySQL loading -> Dashboard data availability.

A blocked gate strictly halts Gold publication and MySQL loading.
"""

import argparse
import json
from pathlib import Path

from src.cdc_quality_recovery import bronze, recovery, silver
from src.cdc_quality_recovery.spark_session import create_spark
from src.database import loader as mysql_loader
from src.gold import publish as gold_publish
from src.ingestion import ingest

ROOT = Path(__file__).resolve().parents[2]
RUN_REPORT_ROOT = ROOT / "reports" / "pipeline_runs"


def run_pipeline(
    *,
    run_ingestion=False,
    source_root="data/source",
    skip_mysql=False,
    load_type="FULL",
    spark=None,
    root=ROOT,
    ingestion_manifest_dir=None,
    bronze_delta_root=None,
    bronze_manifest_root=None,
    silver_delta_root=None,
    silver_manifest_root=None,
    gold_delta_root=None,
    gold_manifest_root=None,
    reconciliation_root=None,
    quality_report_root=None,
    quarantine_root=None,
    checkpoint_dir=None,
    mysql_engine=None,
    policy=None,
):
    """Execute the CareBridge lakehouse pipeline end-to-end with strict gating."""
    root = Path(root).resolve()
    owns_spark = spark is None
    session = spark or create_spark()
    summary = {
        "started_at": recovery.utc_now(),
        "status": "RUNNING",
        "load_type": load_type,
        "stages": {},
    }

    try:
        # 1. Ingestion (only when explicitly requested; never reruns baseline unnecessarily).
        if run_ingestion:
            ingest.run_ingestion(source_root=source_root)
            summary["stages"]["ingestion"] = {"status": "SUCCESS", "source_root": source_root}
        else:
            summary["stages"]["ingestion"] = {"status": "SKIPPED_EXISTING"}

        # 2. Bronze Delta
        bronze_result = bronze.process_latest_batch(
            spark=session,
            manifest_dir=ingestion_manifest_dir,
            root=root,
            delta_root=bronze_delta_root,
            processing_manifest_root=bronze_manifest_root,
        )
        batch_id = bronze_result["batch_id"]
        summary["batch_id"] = batch_id
        summary["stages"]["bronze"] = {
            "status": bronze_result["status"],
            "datasets": len(bronze_result["datasets"]),
        }

        # 3. Silver Delta (quality validation, quarantine, CDC/SCD2, recovery)
        silver_result = silver.process_batch(
            bronze_result,
            session,
            root=root,
            silver_delta_root=silver_delta_root,
            silver_manifest_root=silver_manifest_root,
            quality_report_root=quality_report_root,
            quarantine_root=quarantine_root,
            checkpoint_dir=checkpoint_dir,
            policy=policy,
        )
        summary["stages"]["silver"] = {
            "status": silver_result["status"],
            "quality_gate": silver_result["quality_gate"],
            "gold_allowed": silver_result["gold_allowed"],
        }

        # 4. Gold staging, reconciliation, publication gate & gated publish
        gold_result = gold_publish.publish_gold_batch(
            silver_result,
            session,
            root=root,
            silver_delta_root=silver_delta_root,
            gold_delta_root=gold_delta_root,
            gold_manifest_root=gold_manifest_root,
            reconciliation_root=reconciliation_root,
            ingestion_manifest_dir=ingestion_manifest_dir,
            load_type=load_type,
        )
        summary["stages"]["gold"] = {
            "status": gold_result["status"],
            "publish_allowed": gold_result["publish_allowed"],
            "blocking_reasons": gold_result.get("blocking_reasons", []),
            "tables": len(gold_result.get("tables", [])),
        }

        if not gold_result["publish_allowed"]:
            summary["status"] = "BLOCKED"
            summary["stages"]["mysql"] = {"status": "SKIPPED_GATE_BLOCKED"}
            summary["stages"]["dashboard"] = {"status": "NOT_UPDATED_GATE_BLOCKED"}
            return summary

        # 5. MySQL loading (approved Gold outputs only)
        if skip_mysql:
            summary["stages"]["mysql"] = {"status": "SKIPPED_BY_FLAG"}
            summary["stages"]["dashboard"] = {"status": "PENDING_MYSQL_LOAD"}
        else:
            mysql_result = mysql_loader.load_gold_to_mysql(
                gold_result,
                engine=mysql_engine,
                gold_delta_root=(
                    Path(gold_delta_root)
                    if gold_delta_root is not None
                    else root / "data/gold/delta"
                ),
            )
            summary["stages"]["mysql"] = {
                "status": mysql_result["status"],
                "tables": {k: v["mysql_rows"] for k, v in mysql_result["tables"].items()},
                "views": {k: v["row_count"] for k, v in mysql_result["views"].items()},
            }
            summary["stages"]["dashboard"] = {"status": "READY"}

        summary["status"] = "SUCCESS"
        return summary
    except Exception as error:
        summary["status"] = "FAILED"
        summary["error"] = str(error)
        raise
    finally:
        summary["finished_at"] = recovery.utc_now()
        if owns_spark:
            session.stop()
        run_dir = root / "reports" / "pipeline_runs"
        run_dir.mkdir(parents=True, exist_ok=True)
        run_id = summary.get("batch_id", "latest")
        recovery.save_manifest(run_dir / f"pipeline_{run_id}.json", summary)


def main():
    parser = argparse.ArgumentParser(description="Run CareBridge end-to-end lakehouse pipeline.")
    parser.add_argument("--run-ingestion", action="store_true", help="Run source ingestion before Bronze.")
    parser.add_argument("--source-root", default="data/source", help="Source directory when --run-ingestion is set.")
    parser.add_argument("--skip-mysql", action="store_true", help="Stop after approved Gold Delta publication.")
    parser.add_argument("--load-type", default="FULL", choices=("FULL", "INCREMENTAL"))
    args = parser.parse_args()

    result = run_pipeline(
        run_ingestion=args.run_ingestion,
        source_root=args.source_root,
        skip_mysql=args.skip_mysql,
        load_type=args.load_type,
    )
    print(json.dumps(result, indent=2))
    if result["status"] != "SUCCESS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
