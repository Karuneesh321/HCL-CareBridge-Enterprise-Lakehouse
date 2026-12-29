import hashlib
import json
import os
import re
from pathlib import Path
from datetime import datetime, timezone

from .cdc import apply_event, current_view


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def save_manifest(path, manifest):
    temporary = path.with_suffix(".tmp")

    with temporary.open("w") as file:
        json.dump(manifest, file, indent=2)
        file.flush()
        os.fsync(file.fileno())

    os.replace(temporary, path)


def run_cdc_batch(
    spark,
    events,
    targets,
    policy,
    accepted_keys,
    batch_id,
    checkpoint_dir,
    fail_after=None
):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", batch_id):
        raise ValueError("Invalid batch ID")

    checkpoint_dir = Path(checkpoint_dir)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    path = checkpoint_dir / f"{batch_id}.json"

    fingerprint = hashlib.sha256(
        json.dumps(events, sort_keys=True).encode()
    ).hexdigest()

    previous = {}

    if path.exists():
        previous = json.loads(path.read_text())

        if previous["fingerprint"] != fingerprint:
            raise ValueError(
                "Batch ID reused with different event content"
            )

        if previous["status"] == "SUCCESS":
            return previous

    manifest = {
        "batch_id": batch_id,
        "fingerprint": fingerprint,
        "attempt": previous.get("attempt", 0) + 1,
        "status": "RUNNING",
        "started_at": utc_now(),
        "finished_at": None,
        "total_events": len(events),
        "processed": 0,
        "applied": 0,
        "duplicates": 0,
        "late_arriving": 0,
        "rejected": 0,
        "gold_allowed": False,
        "results": [],
        "error": None
    }

    save_manifest(path, manifest)

    try:
        for index, event in enumerate(events, start=1):
            entity = event.get("entity")

            if entity not in targets:
                result = {
                    "entity": entity,
                    "status": "REJECTED",
                    "reason": "UNKNOWN_TARGET"
                }
            else:
                result = apply_event(
                    spark,
                    event,
                    targets[entity],
                    policy,
                    accepted_keys
                )

            manifest["results"].append(result)
            manifest["processed"] += 1

            metric = {
                "APPLIED": "applied",
                "DUPLICATE": "duplicates",
                "STALE": "late_arriving",
                "REJECTED": "rejected"
            }[result["status"]]

            manifest[metric] += 1

            save_manifest(path, manifest)

            if result["status"] == "REJECTED":
                raise RuntimeError(
                    f"Critical CDC rejection: {result['reason']}"
                )

            if fail_after is not None and index == fail_after:
                raise RuntimeError("INJECTED_PARTIAL_FAILURE")

        manifest["status"] = "SUCCESS"
        manifest["gold_allowed"] = True

    except Exception as error:
        manifest["status"] = "FAILED"
        manifest["error"] = str(error)
        manifest["gold_allowed"] = False

    finally:
        manifest["finished_at"] = utc_now()
        save_manifest(path, manifest)

    return manifest


def publication_decision(
    quality_summary,
    cdc_manifest,
    reconciliation_passed
):
    checks = {
        "quality_gate":
            quality_summary.get("gold_allowed") is True,

        "cdc_batch_success":
            cdc_manifest.get("status") == "SUCCESS"
            and cdc_manifest.get("gold_allowed") is True,

        "reconciliation":
            reconciliation_passed is True
    }

    return {
        "checks": checks,
        "gold_allowed": all(checks.values())
    }


def analytics_patient_view(spark, target_path):
    return current_view(spark, target_path).select(
        "patient_id",
        "city",
        "registration_date",
        "source_sequence",
        "effective_from",
        "effective_to"
    )
