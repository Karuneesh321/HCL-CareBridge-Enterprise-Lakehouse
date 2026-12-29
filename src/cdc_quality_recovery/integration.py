def evaluate_combined_gate(
    ingestion_gate,
    quality_summary,
    cdc_manifest=None,
    *,
    reconciliation_passed,
    load_type="INCREMENTAL"
):
    batch_id = ingestion_gate.get("batch_id")
    reasons = list(
        ingestion_gate.get("blocking_reasons") or []
    )
    pending = list(
        ingestion_gate.get("pending_checks") or []
    )

    if not batch_id:
        reasons.append("MISSING_BATCH_ID")

    if ingestion_gate.get("publish_allowed") is not True:
        reasons.append("INGESTION_GATE_BLOCKED")

    if "pending_checks" not in ingestion_gate:
        pending.append("INGESTION_GATE_METADATA_MISSING")

    if quality_summary.get("batch_id") != batch_id:
        reasons.append("QUALITY_BATCH_ID_MISMATCH")

    if quality_summary.get("gold_allowed") is not True:
        reasons.append("CRITICAL_DATA_QUALITY_FAILURE")

    if reconciliation_passed is not True:
        reasons.append("FINAL_RECONCILIATION_FAILED")

    load_type = load_type.upper()

    if load_type == "INCREMENTAL":
        if not cdc_manifest:
            pending.append("CDC_MANIFEST_REQUIRED")
        else:
            if cdc_manifest.get("batch_id") != batch_id:
                reasons.append("CDC_BATCH_ID_MISMATCH")

            if cdc_manifest.get("status") != "SUCCESS":
                reasons.append("CDC_BATCH_FAILED")
            elif cdc_manifest.get("gold_allowed") is not True:
                if cdc_manifest.get("quality_gate") == "BLOCK":
                    reasons.append("CRITICAL_DATA_QUALITY_FAILURE")
                else:
                    reasons.append("CDC_BATCH_FAILED")

    elif load_type != "FULL":
        reasons.append("UNKNOWN_LOAD_TYPE")

    allowed = not reasons and not pending

    return {
        "batch_id": batch_id,
        "status": "READY" if allowed else "BLOCKED",
        "publish_allowed": allowed,
        "blocking_reasons": sorted(set(reasons)),
        "pending_checks": sorted(set(pending))
    }
