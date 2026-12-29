
"""Load approved Gold Delta tables into the existing CareBridge MySQL schema.

Reuses database/schema.sql, sql/analytics.sql, and
src/database/connection.py without hardcoding credentials.
"""

import argparse
import json
import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from src.database import connection as db_connection

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

SCHEMA_SQL_PATH = ROOT / "database" / "schema.sql"
ANALYTICS_SQL_PATH = ROOT / "sql" / "analytics.sql"
GOLD_MANIFEST_DIR = ROOT / "reports" / "gold"
GOLD_DELTA_ROOT = ROOT / "data" / "gold" / "delta"

# Strict foreign-key insertion order matching database/schema.sql.
LOAD_ORDER = (
    "clinics",
    "patients",
    "appointments",
    "visits",
    "billing",
    "payments",
)

TABLE_COLUMNS = {
    "clinics": (
        "clinic_id", "clinic_name", "city", "region", "active_flag"
    ),
    "patients": (
        "patient_id", "full_name", "date_of_birth", "city",
        "registration_date", "source_system", "updated_at"
    ),
    "appointments": (
        "appointment_id", "patient_id", "clinic_id",
        "appointment_datetime", "appointment_status",
        "booking_channel", "updated_at"
    ),
    "visits": (
        "visit_id", "appointment_id", "patient_id", "clinic_id",
        "visit_datetime", "visit_type", "visit_status"
    ),
    "billing": (
        "bill_id", "visit_id", "bill_date", "gross_amount",
        "discount_amount", "net_amount", "bill_status", "updated_at"
    ),
    "payments": (
        "payment_id", "bill_id", "payment_datetime",
        "payment_amount", "payment_status", "payment_reference"
    ),
}

PRIMARY_KEYS = {
    "clinics": "clinic_id",
    "patients": "patient_id",
    "appointments": "appointment_id",
    "visits": "visit_id",
    "billing": "bill_id",
    "payments": "payment_id",
}

ANALYTICS_VIEWS = (
    "analytics_patient_view",
    "clinic_performance",
    "appointment_summary",
    "monthly_revenue",
    "payment_collection_summary",
    "clinic_revenue",
    "payment_status_summary",
)


def get_mysql_engine():
    """Return a SQLAlchemy engine supporting DB_* and MYSQL_* settings."""
    if (
        os.getenv("DB_HOST")
        or os.getenv("DB_USER")
        or os.getenv("DB_PASSWORD")
        or os.getenv("DB_NAME")
    ):
        return db_connection.get_engine()

    if (
        os.getenv("MYSQL_HOST")
        or os.getenv("MYSQL_USER")
        or os.getenv("MYSQL_PASSWORD")
        or os.getenv("MYSQL_DATABASE")
    ):
        url = URL.create(
            drivername="mysql+pymysql",
            username=os.getenv("MYSQL_USER", "root"),
            password=os.getenv("MYSQL_PASSWORD"),
            host=os.getenv("MYSQL_HOST", "localhost"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE", "carebridge"),
        )
        return create_engine(
            url, pool_pre_ping=True, pool_recycle=3600
        )

    return db_connection.get_engine()


def latest_approved_gold_manifest(manifest_dir=GOLD_MANIFEST_DIR):
    """Return the newest approved Gold manifest."""
    paths = sorted(Path(manifest_dir).glob("gold_*.json"))

    if not paths:
        raise FileNotFoundError(
            f"No Gold manifests found in {manifest_dir}"
        )

    candidates = []

    for path in paths:
        try:
            manifest = json.loads(
                path.read_text(encoding="utf-8")
            )
        except (OSError, json.JSONDecodeError):
            continue

        if (
            isinstance(manifest, dict)
            and manifest.get("status") == "SUCCESS"
            and manifest.get("publish_allowed") is True
        ):
            candidates.append(
                (
                    manifest.get("finished_at") or "",
                    manifest.get("batch_id") or "",
                    path,
                    manifest,
                )
            )

    if not candidates:
        raise ValueError(
            f"No approved Gold manifest found in {manifest_dir}"
        )

    _, _, path, manifest = max(
        candidates, key=lambda item: item[:2]
    )
    return path, manifest


def _split_sql_statements(sql_text):
    """Split SQL scripts into executable statements."""
    statements = []

    for chunk in sql_text.split(";"):
        lines = [
            line
            for line in chunk.splitlines()
            if not line.strip().startswith("--")
        ]

        statement = "\n".join(lines).strip()

        if not statement:
            continue

        if statement.upper().startswith("USE "):
            continue

        statements.append(statement)

    return statements


def apply_sql_file(engine, sql_path):
    """Execute SQL statements inside a transaction."""
    statements = _split_sql_statements(
        Path(sql_path).read_text(encoding="utf-8")
    )

    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))

    return len(statements)


def _read_delta_as_dataframe(table_path):
    """Read the latest active Parquet snapshot of a Delta table."""
    import pyarrow.dataset as ds

    table_path = Path(table_path)
    delta_log = table_path / "_delta_log"

    if not delta_log.is_dir():
        raise FileNotFoundError(
            f"Not a Delta table: {table_path}"
        )

    active_files = set()

    for log_file in sorted(delta_log.glob("*.json")):
        for line in log_file.read_text(
            encoding="utf-8"
        ).splitlines():
            if not line.strip():
                continue

            entry = json.loads(line)

            if "add" in entry:
                active_files.add(entry["add"]["path"])
            elif "remove" in entry:
                active_files.discard(entry["remove"]["path"])

    if not active_files:
        return pd.DataFrame()

    parquet_paths = [
        str(table_path / rel)
        for rel in sorted(active_files)
    ]

    dataset = ds.dataset(parquet_paths, format="parquet")
    return dataset.to_table().to_pandas()


def prepare_table_records(table_name, dataframe):
    """Map Gold DataFrame columns to MySQL schema columns."""
    expected = TABLE_COLUMNS[table_name]
    df = dataframe.copy()

    if table_name == "patients":
        # Gold patients is privacy-safe and excludes PII.
        if "full_name" not in df.columns:
            df["full_name"] = df["patient_id"].map(
                lambda pid: f"REDACTED_{pid}"
            )

        if "date_of_birth" not in df.columns:
            df["date_of_birth"] = None

    missing = [
        col for col in expected if col not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Gold table {table_name} missing columns "
            f"required for MySQL: {missing}"
        )

    df = df[list(expected)].astype(object)
    df = df.where(pd.notna(df), None)

    records = df.to_dict(orient="records")

    for row in records:
        for key, value in row.items():
            if hasattr(value, "to_pydatetime"):
                row[key] = value.to_pydatetime()

    return records


def _upsert_sql(table_name):
    columns = TABLE_COLUMNS[table_name]
    pk = PRIMARY_KEYS[table_name]

    col_list = ", ".join(
        f"`{c}`" for c in columns
    )
    val_list = ", ".join(
        f":{c}" for c in columns
    )
    update_list = ", ".join(
        f"`{c}` = VALUES(`{c}`)"
        for c in columns
        if c != pk
    )

    return text(
        f"INSERT INTO `{table_name}` "
        f"({col_list}) VALUES ({val_list}) "
        f"ON DUPLICATE KEY UPDATE {update_list}"
    )


def _verify_primary_keys(
    conn, table_name, records, batch_size=1000
):
    """Verify that every Gold primary key exists in MySQL."""
    if not records:
        return 0

    pk = PRIMARY_KEYS[table_name]

    expected_keys = {
        row[pk] for row in records
    }

    found_keys = set()
    keys = list(expected_keys)

    for offset in range(0, len(keys), batch_size):
        batch = keys[offset:offset + batch_size]

        params = {
            f"key_{i}": value
            for i, value in enumerate(batch)
        }

        placeholders = ", ".join(
            f":key_{i}" for i in range(len(batch))
        )

        query = text(
            f"SELECT `{pk}` FROM `{table_name}` "
            f"WHERE `{pk}` IN ({placeholders})"
        )

        rows = conn.execute(
            query, params
        ).fetchall()

        found_keys.update(row[0] for row in rows)

    missing = expected_keys - found_keys

    if missing:
        raise RuntimeError(
            f"MySQL primary-key verification failed for "
            f"{table_name}: {len(missing)} Gold records are missing"
        )

    return len(found_keys)


def load_gold_to_mysql(
    gold_manifest,
    engine=None,
    gold_delta_root=GOLD_DELTA_ROOT,
    schema_sql_path=SCHEMA_SQL_PATH,
    analytics_sql_path=ANALYTICS_SQL_PATH,
    batch_size=1000,
):
    """Load approved Gold data into MySQL with key and view verification."""
    if (
        not isinstance(gold_manifest, dict)
        or gold_manifest.get("status") != "SUCCESS"
        or gold_manifest.get("publish_allowed") is not True
    ):
        raise ValueError(
            "Refusing to load unapproved Gold manifest into MySQL"
        )

    batch_id = gold_manifest["batch_id"]
    gold_delta_root = Path(gold_delta_root)

    tables_meta = {
        item["table"]: item
        for item in gold_manifest.get("tables", [])
    }

    # Read and prepare all six tables before touching MySQL.
    prepared = {}

    for table in LOAD_ORDER:
        table_path = gold_delta_root / table
        df = _read_delta_as_dataframe(table_path)

        prepared[table] = prepare_table_records(table, df)

        expected_count = tables_meta.get(
            table, {}
        ).get("row_count")

        if (
            expected_count is not None
            and len(prepared[table]) != expected_count
        ):
            raise ValueError(
                f"Gold row count mismatch for {table}: "
                f"manifest={expected_count}, "
                f"read={len(prepared[table])}"
            )

    active_engine = engine or get_mysql_engine()

    schema_statements = apply_sql_file(
        active_engine, schema_sql_path
    )

    loaded_counts = {}

    with active_engine.begin() as conn:
        for table in LOAD_ORDER:
            records = prepared[table]

            if records:
                stmt = _upsert_sql(table)

                for offset in range(
                    0, len(records), batch_size
                ):
                    conn.execute(
                        stmt,
                        records[offset:offset + batch_size],
                    )

            verified_keys = _verify_primary_keys(
                conn, table, records, batch_size
            )

            actual = int(
                conn.execute(
                    text(
                        f"SELECT COUNT(*) FROM `{table}`"
                    )
                ).scalar()
            )

            loaded_counts[table] = {
                "gold_rows": len(records),
                "verified_gold_keys": verified_keys,
                "mysql_rows": actual,
                "status": (
                    "PASSED"
                    if verified_keys == len(records)
                    else "FAILED"
                ),
            }

            if verified_keys != len(records):
                raise RuntimeError(
                    f"MySQL verification failed for {table}: "
                    f"Gold rows={len(records)}, "
                    f"verified keys={verified_keys}"
                )

    view_statements = apply_sql_file(
        active_engine, analytics_sql_path
    )

    view_results = {}

    with active_engine.connect() as conn:
        for view in ANALYTICS_VIEWS:
            row_count = int(
                conn.execute(
                    text(
                        f"SELECT COUNT(*) FROM `{view}`"
                    )
                ).scalar()
            )

            view_results[view] = {
                "row_count": row_count,
                "status": "PASSED",
            }

    return {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "schema_statements_applied": schema_statements,
        "view_statements_applied": view_statements,
        "tables": loaded_counts,
        "views": view_results,
    }


def main():
    parser = argparse.ArgumentParser(
        description="Load approved Gold Delta tables into MySQL."
    )

    parser.add_argument(
        "--manifest",
        help=(
            "Path to an approved Gold manifest "
            "(defaults to latest approved)."
        ),
    )

    parser.add_argument(
        "--gold-dir",
        default=str(GOLD_DELTA_ROOT),
        help=(
            "Directory containing Gold Delta tables "
            "(default: data/gold/delta)."
        ),
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Rows per MySQL upsert batch (default: 1000).",
    )

    args = parser.parse_args()

    if args.manifest:
        manifest = json.loads(
            Path(args.manifest).read_text(encoding="utf-8")
        )
    else:
        _, manifest = latest_approved_gold_manifest()

    summary = load_gold_to_mysql(
        manifest,
        gold_delta_root=args.gold_dir,
        batch_size=args.batch_size,
    )

    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
