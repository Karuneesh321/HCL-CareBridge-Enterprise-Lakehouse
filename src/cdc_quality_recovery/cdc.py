import hashlib
import json
from datetime import datetime, timezone

from delta import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, StringType

from .quality import SCHEMAS, validate_row


SUPPORTED_ENTITIES = {"patients", "billing"}


def normalize_timestamp(value):
    value = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if value.tzinfo:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)

    return value.strftime("%Y-%m-%d %H:%M:%S.%f")


def initialize_snapshot(spark, entity, source_path, target_path):
    if entity not in SUPPORTED_ENTITIES:
        raise ValueError("Unsupported CDC entity")

    if DeltaTable.isDeltaTable(spark, target_path):
        return

    fields = SCHEMAS[entity]
    key = fields[0]

    source = spark.read.option("header", True).csv(source_path)

    snapshot = (
        source.select(*fields)
        .withColumn("source_sequence", F.lit(0).cast("long"))
        .withColumn(
            "effective_from",
            F.date_format(
                F.to_timestamp("updated_at"),
                "yyyy-MM-dd HH:mm:ss.SSSSSS"
            )
        )
        .withColumn("effective_to", F.lit(None).cast("string"))
        .withColumn("current_flag", F.lit(True))
        .withColumn("is_deleted", F.lit(False))
        .withColumn("event_hash", F.lit("BASELINE"))
        .withColumn("event_operation", F.lit("BASELINE"))
    )

    if snapshot.filter(
        F.col(key).isNull()
        | F.col("effective_from").isNull()
    ).limit(1).count():
        raise ValueError("Invalid baseline snapshot")

    if snapshot.groupBy(key).count().filter(
        "count > 1"
    ).limit(1).count():
        raise ValueError("Duplicate baseline business keys")

    snapshot.write.format("delta").save(target_path)


def event_digest(event, timestamp):
    canonical = {
        "entity": event["entity"],
        "business_key": event["business_key"],
        "operation": event["operation"].upper(),
        "source_sequence": event["source_sequence"],
        "event_timestamp": timestamp,
        "payload": event.get("payload", {})
    }

    return hashlib.sha256(
        json.dumps(
            canonical, sort_keys=True
        ).encode("utf-8")
    ).hexdigest()


def apply_event(
    spark, event, target_path, policy, accepted_keys=None
):
    accepted_keys = accepted_keys or {}

    entity = event.get("entity")
    operation = str(event.get("operation", "")).upper()
    key = str(event.get("business_key", "")).strip()
    sequence = event.get("source_sequence")

    def result(status, reason=""):
        return {
            "entity": entity,
            "business_key": key,
            "source_sequence": sequence,
            "operation": operation,
            "status": status,
            "reason": reason
        }

    if entity not in SUPPORTED_ENTITIES:
        return result("REJECTED", "UNSUPPORTED_ENTITY")

    if operation not in {"INSERT", "UPDATE", "DELETE"}:
        return result("REJECTED", "INVALID_OPERATION")

    if (
        not key
        or type(sequence) is not int
        or sequence <= 0
    ):
        return result("REJECTED", "INVALID_EVENT_KEY_OR_SEQUENCE")

    try:
        timestamp = normalize_timestamp(event["event_timestamp"])
    except (KeyError, ValueError, TypeError, AttributeError):
        return result("REJECTED", "INVALID_EVENT_TIMESTAMP")

    payload = event.get("payload", {})

    if not isinstance(payload, dict):
        return result("REJECTED", "INVALID_PAYLOAD")

    fields = SCHEMAS[entity]
    pk = fields[0]

    if set(payload) - set(fields):
        return result("REJECTED", "UNEXPECTED_PAYLOAD_FIELDS")

    if pk in payload and str(payload[pk]) != key:
        return result("REJECTED", "BUSINESS_KEY_MISMATCH")

    digest = event_digest(event, timestamp)
    table = DeltaTable.forPath(spark, target_path)

    history = table.toDF().filter(F.col(pk) == key)

    previous = history.filter(
        F.col("source_sequence") == sequence
    ).select("event_hash").take(1)

    if previous:
        if previous[0]["event_hash"] == digest:
            return result("DUPLICATE", "EVENT_ALREADY_APPLIED")
        return result("REJECTED", "CONFLICTING_EVENT_SEQUENCE")

    current_rows = history.filter(
        F.col("current_flag")
    ).take(2)

    if len(current_rows) > 1:
        raise RuntimeError("Multiple current versions detected")

    current = (
        current_rows[0].asDict()
        if current_rows else None
    )

    if current:
        if sequence < current["source_sequence"]:
            return result("STALE", "OLDER_SOURCE_SEQUENCE")

        if timestamp <= current["effective_from"]:
            return result("REJECTED", "NON_MONOTONIC_EVENT_TIME")

    if operation == "INSERT":
        if current and not current["is_deleted"]:
            return result("REJECTED", "KEY_ALREADY_EXISTS")

        row = {
            field: "" if payload.get(field) is None else str(payload[field])
            for field in fields
        }

    elif operation == "UPDATE":
        if not current or current["is_deleted"]:
            return result("REJECTED", "ACTIVE_KEY_NOT_FOUND")

        row = {
            field: current.get(field) or ""
            for field in fields
        }

        row.update({
            field: "" if value is None else str(value)
            for field, value in payload.items()
        })

    else:
        if not current or current["is_deleted"]:
            return result("REJECTED", "ACTIVE_KEY_NOT_FOUND")

        row = {
            field: current.get(field) or ""
            for field in fields
        }

    row[pk] = key

    if operation != "DELETE":
        row["updated_at"] = timestamp

        for field in policy.get(entity, {}):
            row[field] = row[field].strip().upper()

        reasons = validate_row(
            entity, row, policy, accepted_keys
        )

        if reasons:
            return result("REJECTED", ";".join(reasons))

    version = {
        **row,
        "source_sequence": sequence,
        "effective_from": timestamp,
        "effective_to": None,
        "current_flag": True,
        "is_deleted": operation == "DELETE",
        "event_hash": digest,
        "event_operation": operation
    }

    staged = []

    if current:
        staged.append({
            **version,
            "_merge_key": key
        })

    staged.append({
        **version,
        "_merge_key": None
    })

    schema = StructType(
        list(table.toDF().schema.fields)
        + [StructField("_merge_key", StringType(), True)]
    )

    staged_df = spark.createDataFrame(staged, schema)

    values = {
        field.name: f"s.`{field.name}`"
        for field in table.toDF().schema.fields
    }

    (
        table.alias("t")
        .merge(
            staged_df.alias("s"),
            f"t.{pk} = s._merge_key AND t.current_flag = true"
        )
        .whenMatchedUpdate(set={
            "effective_to": "s.effective_from",
            "current_flag": "false"
        })
        .whenNotMatchedInsert(
            condition="s._merge_key IS NULL",
            values=values
        )
        .execute()
    )

    return result("APPLIED")


def current_view(spark, target_path):
    return (
        spark.read.format("delta").load(target_path)
        .filter(
            F.col("current_flag")
            & ~F.col("is_deleted")
        )
    )


def historical_view(spark, target_path, as_of):
    timestamp = normalize_timestamp(as_of)

    return (
        spark.read.format("delta").load(target_path)
        .filter(
            (F.col("effective_from") <= timestamp)
            & (
                F.col("effective_to").isNull()
                | (F.col("effective_to") > timestamp)
            )
            & ~F.col("is_deleted")
        )
    )
