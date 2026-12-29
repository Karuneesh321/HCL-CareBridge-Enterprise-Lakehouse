"""Build, reconcile, gate, and publish analytics-ready Gold Delta tables.

Reuses existing Silver manifests/tables, CDC current views, quality summaries,
reconciliation helpers, recovery atomic manifest writes, and publication gates.
"""

import json
import tempfile
from decimal import Decimal
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, IntegerType, TimestampType

from src.cdc_quality_recovery import (
    batch_adapter,
    cdc,
    integration,
    recovery,
    silver,
)
from src.cdc_quality_recovery.spark_session import create_spark
from src.reconciliation import publication_gate

ROOT = Path(__file__).resolve().parents[2]
SILVER_MANIFEST_DIR = silver.SILVER_MANIFEST_ROOT
GOLD_DELTA_ROOT = ROOT / "data" / "gold" / "delta"
GOLD_MANIFEST_ROOT = ROOT / "reports" / "gold"
RECONCILIATION_ROOT = ROOT / "reports" / "reconciliation"
INGESTION_MANIFEST_DIR = batch_adapter.MANIFEST_DIR

CORE_TABLES = (
    "clinics",
    "patients",
    "appointments",
    "visits",
    "billing",
    "payments",
)

ANALYTICS_TABLES = (
    "clinic_performance",
    "appointment_summary",
    "visit_summary",
    "monthly_revenue",
    "payment_collection_summary",
    "clinic_revenue",
    "payment_status_summary",
)

FINANCIAL_METRICS = {
    "billing": ("gross_amount", "discount_amount", "net_amount"),
    "payments": ("payment_amount",),
}

PII_FORBIDDEN_COLUMNS = ("full_name", "date_of_birth")


def _dec(value):
    if value is None:
        return Decimal("0.00")
    return Decimal(str(value)).quantize(Decimal("0.01"))


def _read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _format_path(path, root):
    resolved = Path(path).resolve()
    root_resolved = Path(root).resolve()
    if resolved.is_relative_to(root_resolved):
        return resolved.relative_to(root_resolved).as_posix()
    return str(resolved)


def _save_json(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    recovery.save_manifest(path, payload)
    return path


def latest_successful_silver_manifest(manifest_dir=SILVER_MANIFEST_DIR):
    """Return the newest Silver processing manifest with status SUCCESS."""
    paths = sorted(Path(manifest_dir).glob("silver_*.json"))
    if not paths:
        raise FileNotFoundError(f"No Silver processing manifests in {manifest_dir}")
    candidates = []
    for path in paths:
        try:
            manifest = _read_json(path)
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(manifest, dict) or manifest.get("status") != "SUCCESS":
            continue
        finished_at = manifest.get("finished_at") or ""
        batch_id = manifest.get("batch_id") or ""
        candidates.append((finished_at, batch_id, path.name, path, manifest))
    if not candidates:
        raise ValueError(f"No successful Silver processing manifest in {manifest_dir}")
    _, _, _, path, manifest = max(candidates, key=lambda item: item[:3])
    return path, manifest


def _read_silver_active(spark, silver_delta_root, dataset):
    path = str(Path(silver_delta_root) / dataset)
    if not DeltaTable.isDeltaTable(spark, path):
        raise ValueError(f"Missing Silver Delta table for {dataset}: {path}")
    if dataset in cdc.SUPPORTED_ENTITIES:
        return cdc.current_view(spark, path)
    return spark.read.format("delta").load(path)


def _sum_decimal(frame, column):
    row = frame.agg(
        F.coalesce(F.sum(F.col(column).cast(DecimalType(18, 2))), F.lit(Decimal("0.00"))).alias("total")
    ).first()
    return _dec(row["total"])


def _build_core_tables(silver_frames):
    """Transform Silver active string DataFrames into typed, privacy-safe Gold DataFrames."""
    clinics = silver_frames["clinics"].select(
        F.col("clinic_id"),
        F.col("clinic_name"),
        F.col("city"),
        F.col("region"),
        F.col("active_flag").cast(IntegerType()).alias("active_flag"),
    )

    # Privacy-safe patient analytics: strictly excludes full_name and date_of_birth.
    patients = silver_frames["patients"].select(
        F.col("patient_id"),
        F.col("city"),
        F.to_date(F.col("registration_date")).cast(DateType()).alias("registration_date"),
        F.col("source_system"),
        F.to_timestamp(F.col("updated_at")).cast(TimestampType()).alias("updated_at"),
        F.col("source_sequence"),
        F.col("effective_from"),
        F.col("effective_to"),
    )

    appointments = silver_frames["appointments"].select(
        F.col("appointment_id"),
        F.col("patient_id"),
        F.col("clinic_id"),
        F.to_timestamp(F.col("appointment_datetime")).cast(TimestampType()).alias("appointment_datetime"),
        F.col("appointment_status"),
        F.col("booking_channel"),
        F.to_timestamp(F.col("updated_at")).cast(TimestampType()).alias("updated_at"),
    )

    visits = silver_frames["visits"].select(
        F.col("visit_id"),
        F.col("appointment_id"),
        F.col("patient_id"),
        F.col("clinic_id"),
        F.to_timestamp(F.col("visit_datetime")).cast(TimestampType()).alias("visit_datetime"),
        F.col("visit_type"),
        F.col("visit_status"),
    )

    billing = silver_frames["billing"].select(
        F.col("bill_id"),
        F.col("visit_id"),
        F.to_date(F.col("bill_date")).cast(DateType()).alias("bill_date"),
        F.col("gross_amount").cast(DecimalType(12, 2)).alias("gross_amount"),
        F.col("discount_amount").cast(DecimalType(12, 2)).alias("discount_amount"),
        F.col("net_amount").cast(DecimalType(12, 2)).alias("net_amount"),
        F.col("bill_status"),
        F.to_timestamp(F.col("updated_at")).cast(TimestampType()).alias("updated_at"),
    )

    payments = silver_frames["payments"].select(
        F.col("payment_id"),
        F.col("bill_id"),
        F.to_timestamp(F.col("payment_datetime")).cast(TimestampType()).alias("payment_datetime"),
        F.col("payment_amount").cast(DecimalType(12, 2)).alias("payment_amount"),
        F.col("payment_status"),
        F.col("payment_reference"),
    )

    return {
        "clinics": clinics,
        "patients": patients,
        "appointments": appointments,
        "visits": visits,
        "billing": billing,
        "payments": payments,
    }


def _build_analytics_tables(core):
    """Create curated analytics marts matching sql/analytics.sql views."""
    clinics = core["clinics"]
    appointments = core["appointments"]
    visits = core["visits"]
    billing = core["billing"]
    payments = core["payments"]

    clinic_appt = appointments.groupBy("clinic_id").agg(
        F.countDistinct("appointment_id").alias("total_appointments")
    )
    clinic_visit = visits.groupBy("clinic_id").agg(
        F.countDistinct("visit_id").alias("total_visits")
    )
    clinic_performance = (
        clinics.select("clinic_id", "clinic_name", "city", "region")
        .join(clinic_appt, on="clinic_id", how="left")
        .join(clinic_visit, on="clinic_id", how="left")
        .withColumn("total_appointments", F.coalesce(F.col("total_appointments"), F.lit(0)))
        .withColumn("total_visits", F.coalesce(F.col("total_visits"), F.lit(0)))
        .withColumn(
            "visit_conversion_rate",
            F.when(
                F.col("total_appointments") > 0,
                F.round(F.col("total_visits") / F.col("total_appointments") * 100, 2),
            ).otherwise(F.lit(0.0)),
        )
    )

    appointment_summary = appointments.groupBy(
        "appointment_status", "booking_channel"
    ).agg(F.count("*").alias("total_appointments"))

    visit_summary = visits.groupBy(
        "visit_type", "visit_status"
    ).agg(F.count("*").alias("total_visits"))

    monthly_revenue = billing.groupBy(
        F.date_format(F.col("bill_date"), "yyyy-MM").alias("revenue_month")
    ).agg(
        F.count("*").alias("total_bills"),
        F.sum("gross_amount").cast(DecimalType(18, 2)).alias("gross_revenue"),
        F.sum("discount_amount").cast(DecimalType(18, 2)).alias("total_discount"),
        F.sum("net_amount").cast(DecimalType(18, 2)).alias("net_revenue"),
    ).orderBy("revenue_month")

    success_payments = (
        payments.filter(F.col("payment_status") == "SUCCESS")
        .groupBy("bill_id")
        .agg(F.sum("payment_amount").cast(DecimalType(18, 2)).alias("amount_paid"))
    )
    payment_collection_summary = (
        billing.select("bill_id", "bill_date", "net_amount")
        .join(success_payments, on="bill_id", how="left")
        .withColumn("amount_paid", F.coalesce(F.col("amount_paid"), F.lit(Decimal("0.00"))).cast(DecimalType(18, 2)))
        .withColumn("outstanding_amount", (F.col("net_amount") - F.col("amount_paid")).cast(DecimalType(18, 2)))
    )

    clinic_revenue = (
        clinics.select("clinic_id", "clinic_name")
        .join(visits.select("visit_id", "clinic_id"), on="clinic_id", how="inner")
        .join(billing.select("bill_id", "visit_id", "net_amount"), on="visit_id", how="inner")
        .groupBy("clinic_id", "clinic_name")
        .agg(
            F.countDistinct("bill_id").alias("total_bills"),
            F.sum("net_amount").cast(DecimalType(18, 2)).alias("total_net_revenue"),
        )
    )

    payment_status_summary = payments.groupBy("payment_status").agg(
        F.count("*").alias("payment_count"),
        F.sum("payment_amount").cast(DecimalType(18, 2)).alias("total_payment_amount"),
    )

    return {
        "clinic_performance": clinic_performance,
        "appointment_summary": appointment_summary,
        "visit_summary": visit_summary,
        "monthly_revenue": monthly_revenue,
        "payment_collection_summary": payment_collection_summary,
        "clinic_revenue": clinic_revenue,
        "payment_status_summary": payment_status_summary,
    }


def reconcile_silver_manifest(silver_manifest, silver_frames):
    """Reconcile Silver Delta active counts against the Silver manifest."""
    by_name = {item["dataset"]: item for item in silver_manifest.get("datasets", [])}
    checks = []
    for dataset in CORE_TABLES:
        item = by_name.get(dataset)
        actual_count = silver_frames[dataset].count()
        manifest_count = item.get("silver_row_count") if item else None
        passed = item is not None and item.get("status") == "SUCCESS" and actual_count == manifest_count
        checks.append({
            "dataset": dataset,
            "manifest_silver_count": manifest_count,
            "actual_silver_count": actual_count,
            "difference": None if manifest_count is None else actual_count - manifest_count,
            "status": "PASSED" if passed else "FAILED",
        })
    overall_passed = all(c["status"] == "PASSED" for c in checks)
    return {
        "batch_id": silver_manifest.get("batch_id"),
        "checked_at": recovery.utc_now(),
        "status": "PASSED" if overall_passed else "FAILED",
        "datasets": checks,
    }


def reconcile_gold_against_silver(batch_id, silver_frames, gold_core):
    """Reconcile Gold staged Delta counts, financials, and privacy against Silver."""
    count_checks = []
    financial_checks = []
    for dataset in CORE_TABLES:
        silver_count = silver_frames[dataset].count()
        gold_count = gold_core[dataset].count()
        count_checks.append({
            "dataset": dataset,
            "silver_count": silver_count,
            "gold_count": gold_count,
            "difference": gold_count - silver_count,
            "status": "PASSED" if silver_count == gold_count else "FAILED",
        })

    for dataset, columns in FINANCIAL_METRICS.items():
        for col in columns:
            silver_total = _sum_decimal(silver_frames[dataset], col)
            gold_total = _sum_decimal(gold_core[dataset], col)
            diff = gold_total - silver_total
            financial_checks.append({
                "dataset": dataset,
                "metric": col,
                "silver_total": str(silver_total),
                "gold_total": str(gold_total),
                "difference": str(diff),
                "status": "PASSED" if diff == Decimal("0.00") else "FAILED",
            })

    patient_cols = set(gold_core["patients"].columns)
    exposed_pii = sorted(col for col in PII_FORBIDDEN_COLUMNS if col in patient_cols)
    privacy_passed = not exposed_pii

    counts_ok = all(c["status"] == "PASSED" for c in count_checks)
    financials_ok = all(c["status"] == "PASSED" for c in financial_checks)
    overall_passed = counts_ok and financials_ok and privacy_passed

    return {
        "batch_id": batch_id,
        "checked_at": recovery.utc_now(),
        "status": "PASSED" if overall_passed else "FAILED",
        "privacy_check": {
            "status": "PASSED" if privacy_passed else "FAILED",
            "exposed_pii_columns": exposed_pii,
        },
        "count_checks": count_checks,
        "financial_checks": financial_checks,
    }


def _evaluate_ingestion_gate(batch_id, ingestion_manifest_dir):
    manifest_path = Path(ingestion_manifest_dir) / f"batch_{batch_id}.json"
    if not manifest_path.is_file():
        return None, None
    batch = _read_json(manifest_path)
    return batch, publication_gate.evaluate_publication_gate(batch)


def publish_gold_batch(
    silver_manifest,
    spark,
    root=ROOT,
    silver_delta_root=None,
    gold_delta_root=None,
    gold_manifest_root=None,
    reconciliation_root=None,
    ingestion_manifest_dir=None,
    load_type="FULL",
):
    """Build staged Gold tables, enforce gates, and publish only when approved."""
    root = Path(root).resolve()
    silver_delta_root = Path(silver_delta_root) if silver_delta_root is not None else root / "data/silver/delta"
    gold_delta_root = Path(gold_delta_root) if gold_delta_root is not None else root / "data/gold/delta"
    gold_manifest_root = Path(gold_manifest_root) if gold_manifest_root is not None else root / "reports/gold"
    reconciliation_root = Path(reconciliation_root) if reconciliation_root is not None else root / "reports/reconciliation"
    ingestion_manifest_dir = (
        Path(ingestion_manifest_dir) if ingestion_manifest_dir is not None else root / "reports/ingestion"
    )

    batch_id = silver_manifest["batch_id"]
    quality_path = silver_manifest.get("quality_summary_path")
    if quality_path:
        q_file = Path(quality_path) if Path(quality_path).is_absolute() else root / quality_path
        quality_summary = _read_json(q_file) if q_file.is_file() else {"batch_id": batch_id, "gold_allowed": False}
    else:
        quality_summary = {"batch_id": batch_id, "gold_allowed": False}

    silver_frames = {ds: _read_silver_active(spark, silver_delta_root, ds) for ds in CORE_TABLES}
    silver_recon = reconcile_silver_manifest(silver_manifest, silver_frames)
    silver_recon_path = _save_json(reconciliation_root / f"silver_reconciliation_{batch_id}.json", silver_recon)

    with tempfile.TemporaryDirectory(prefix="carebridge-gold-stage-") as staging:
        staging_root = Path(staging)
        core_dfs = _build_core_tables(silver_frames)
        analytics_dfs = _build_analytics_tables(core_dfs)
        all_dfs = {**core_dfs, **analytics_dfs}

        for name, df in all_dfs.items():
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(staging_root / name))
            )

        staged_core = {
            name: spark.read.format("delta").load(str(staging_root / name))
            for name in CORE_TABLES
        }
        gold_recon = reconcile_gold_against_silver(batch_id, silver_frames, staged_core)
        gold_recon_path = _save_json(reconciliation_root / f"gold_reconciliation_{batch_id}.json", gold_recon)

        downstream_checks = {
            "silver_reconciliation": silver_recon["status"],
            "critical_quality": "PASSED" if quality_summary.get("gold_allowed") is True else "FAILED",
            "gold_reconciliation": gold_recon["status"],
        }

        ingestion_batch, _ = _evaluate_ingestion_gate(batch_id, ingestion_manifest_dir)
        if ingestion_batch is not None:
            ing_gate_result = publication_gate.evaluate_publication_gate(ingestion_batch, downstream_checks)
            combined_input_gate = {
                "batch_id": batch_id,
                "status": ing_gate_result["status"],
                "publish_allowed": ing_gate_result["publish_allowed"],
                "blocking_reasons": ing_gate_result["blocking_reasons"],
                "pending_checks": ing_gate_result["pending_checks"],
            }
        else:
            # No ingestion manifest supplied (e.g. direct unit test of Silver->Gold gate).
            combined_input_gate = {
                "batch_id": batch_id,
                "status": "APPROVED" if all(v == "PASSED" for v in downstream_checks.values()) else "BLOCKED",
                "publish_allowed": all(v == "PASSED" for v in downstream_checks.values()),
                "blocking_reasons": [f"{k}: {v}" for k, v in downstream_checks.items() if v != "PASSED"],
                "pending_checks": [],
            }
            ing_gate_result = {**combined_input_gate, "downstream_checks": downstream_checks}

        reconciliation_passed = (
            silver_recon["status"] == "PASSED" and gold_recon["status"] == "PASSED"
        )
        combined_gate = integration.evaluate_combined_gate(
            combined_input_gate,
            quality_summary,
            cdc_manifest=silver_manifest if load_type.upper() == "INCREMENTAL" else None,
            reconciliation_passed=reconciliation_passed,
            load_type=load_type,
        )
        gate_report = {
            "batch_id": batch_id,
            "evaluated_at": recovery.utc_now(),
            "downstream_checks": downstream_checks,
            "ingestion_publication_gate": ing_gate_result,
            "combined_gate": combined_gate,
            "status": combined_gate["status"],
            "publish_allowed": combined_gate["publish_allowed"],
            "blocking_reasons": combined_gate["blocking_reasons"],
            "pending_checks": combined_gate["pending_checks"],
        }
        gate_path = _save_json(reconciliation_root / f"publication_gate_{batch_id}.json", gate_report)

        if not combined_gate["publish_allowed"]:
            blocked = {
                "batch_id": batch_id,
                "status": "BLOCKED",
                "publish_allowed": False,
                "finished_at": recovery.utc_now(),
                "blocking_reasons": combined_gate["blocking_reasons"],
                "pending_checks": combined_gate["pending_checks"],
                "silver_reconciliation_path": _format_path(silver_recon_path, root),
                "gold_reconciliation_path": _format_path(gold_recon_path, root),
                "publication_gate_path": _format_path(gate_path, root),
                "tables": [],
            }
            _save_json(gold_manifest_root / f"gold_{batch_id}.json", blocked)
            return blocked

        # All gates approved -> publish staged Gold Delta tables.
        published_tables = []
        gold_delta_root.mkdir(parents=True, exist_ok=True)
        for name in (*CORE_TABLES, *ANALYTICS_TABLES):
            staged_df = spark.read.format("delta").load(str(staging_root / name))
            target_path = gold_delta_root / name
            (
                staged_df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(target_path))
            )
            published_tables.append({
                "table": name,
                "category": "core" if name in CORE_TABLES else "analytics",
                "row_count": spark.read.format("delta").load(str(target_path)).count(),
                "delta_path": _format_path(target_path, root),
                "status": "SUCCESS",
            })

    result = {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "publish_allowed": True,
        "finished_at": recovery.utc_now(),
        "silver_reconciliation_path": _format_path(silver_recon_path, root),
        "gold_reconciliation_path": _format_path(gold_recon_path, root),
        "publication_gate_path": _format_path(gate_path, root),
        "tables": published_tables,
    }
    _save_json(gold_manifest_root / f"gold_{batch_id}.json", result)
    return result


def publish_latest_gold_batch(
    spark=None,
    silver_manifest_dir=None,
    root=ROOT,
    silver_delta_root=None,
    gold_delta_root=None,
    gold_manifest_root=None,
    reconciliation_root=None,
    ingestion_manifest_dir=None,
    load_type="FULL",
):
    """Publish Gold Delta tables from the latest successful Silver manifest."""
    _, silver_manifest = latest_successful_silver_manifest(
        silver_manifest_dir or SILVER_MANIFEST_DIR
    )
    owns_spark = spark is None
    session = spark or create_spark()
    try:
        return publish_gold_batch(
            silver_manifest,
            session,
            root=root,
            silver_delta_root=silver_delta_root,
            gold_delta_root=gold_delta_root,
            gold_manifest_root=gold_manifest_root,
            reconciliation_root=reconciliation_root,
            ingestion_manifest_dir=ingestion_manifest_dir,
            load_type=load_type,
        )
    finally:
        if owns_spark:
            session.stop()


if __name__ == "__main__":
    summary = publish_latest_gold_batch()
    print(json.dumps(summary, indent=2))
    if not summary["publish_allowed"]:
        raise SystemExit(1)
