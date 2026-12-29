# CareBridge – Individual Engineering Report

## Author & Role

- **Author:** Karunesh Pandey (`Karuneesh321`)
- **Email:** `karuneshp75@gmail.com`
- **Role:** Team Leader & Platform Integration Engineer
- **Project:** HCL CareBridge – Enterprise Lakehouse & Healthcare Analytics Platform (HCL Hackathon – Day 08 | Azure Data Engineering)
- **Repository:** `HCL-CareBridge-Enterprise-Lakehouse`
- **Active Integration Branch:** `feature/silver-layer-integration`
- **Date:** 2026-12-29

---

## 1. Executive Summary

As Team Leader and Platform Integration Engineer, I established the repository foundation, coordinated all teammate feature branches and pull requests (`PR #1` through `PR #6`), implemented the Delta Bronze processing layer and batch adapter, and completed the remaining end-to-end platform integration spanning **Silver Delta**, **Gold Delta**, **Reconciliation & Publication Gating**, **Gold-to-MySQL Loading**, **Streamlit Analytics Dashboard**, and **End-to-End Pipeline Orchestration**.

The platform processes **44,025 synthetic healthcare records** across six datasets (`patients`, `clinics`, `appointments`, `visits`, `billing`, `payments`) through a local Azure-equivalent medallion lakehouse built with **Python 3.12**, **PySpark 3.5.6**, **Delta Lake 3.3.2**, **MySQL (SQLAlchemy + PyMySQL)**, and **Streamlit**.

---

## 2. Responsibilities & Completed Work

### 2.1 Project Foundation & Governance (Merged)
- **Commits:** `9d2d73e`, `9be4243`, `68093dd`, `4c3271d`, `f0684d9` (`PR #1`, `PR #2`)
- Created the repository structure, configuration scaffolding, `.gitignore`, `requirements.txt`, `README.md`, and project structure smoke tests (`tests/test_project_structure.py`).
- Established branching strategy (`develop` + feature branches) and coordinated PR reviews across all contributors.

### 2.2 Team Pull Request Integration & Reviews (Merged)
| PR | Source Branch | Contributor | Key Deliverable Integrated |
|---|---|---|---|
| PR #1 | `feature/platform-foundation` | Karunesh Pandey | Foundation, directory layout, smoke tests |
| PR #2 | `Karuneesh321-patch-1` | Karunesh Pandey | CI workflow cleanup |
| PR #3 | `feature/ingestion-reconciliation` | `Kushi-14` | Synthetic data generation, metadata-driven ingestion, date chronology fix (`d3f26cf`), ingestion reconciliation, scorecards & publication gate |
| PR #4 | `feature/cdc-quality-recovery` | Deekshith R | Quality validator & quarantine, Delta CDC + SCD Type 2, checkpoint recovery, combined publication gate, corrected 44,025-row baseline verification |
| PR #5 | `feature/mysql-analytics` | `PrajnaBR24` | MySQL DDL (`database/schema.sql`), 7 analytical views (`sql/analytics.sql`), SQLAlchemy connector (`src/database/connection.py`) |
| PR #6 | `feature/platform-integration` | Karunesh Pandey | Delta Bronze processing (`bronze.py`), batch adapter (`batch_adapter.py`), automated Bronze & adapter test suites |

### 2.3 Batch Adapter & Delta Bronze Layer (Merged — `77bc746`)
- [`src/cdc_quality_recovery/batch_adapter.py`](../src/cdc_quality_recovery/batch_adapter.py)
  - Discovers the newest valid successful ingestion manifest with UTC timezone normalization and deterministic tie-breaking.
  - Validates dataset completeness, batch ID consistency, and safe in-repository paths (blocks path traversal and escaping symlinks).
  - Stages Bronze CSVs cleanly into `quality.validate_batch()`.
- [`src/cdc_quality_recovery/bronze.py`](../src/cdc_quality_recovery/bronze.py)
  - Preflights all six CSV headers, field counts, and `batch_id` metadata before any Delta write occurs.
  - Writes idempotent Delta Bronze tables keyed on `(primary_key, batch_id)` with metadata (`batch_id`, `ingestion_time`, `source_file`).
  - Persists processing manifest `reports/bronze/bronze_6c92f6e3378040b1b63f573920828f3e.json` (`status: SUCCESS`, 44,025 rows across 6 datasets).
- Tests: [`tests/cdc_quality_recovery/test_batch_adapter.py`](../tests/cdc_quality_recovery/test_batch_adapter.py) and [`tests/cdc_quality_recovery/test_bronze.py`](../tests/cdc_quality_recovery/test_bronze.py).

### 2.4 Silver Delta Layer & Audit Fixes (Current Branch)
- [`src/cdc_quality_recovery/silver.py`](../src/cdc_quality_recovery/silver.py)
  - Preflights all six Bronze Delta tables (Delta format, schema, safe paths, manifest row count parity) before any Silver write.
  - Reuses `quality.validate_batch()` with `config/cdc_quality_policy.json` and writes `quality_summary.json` and `quarantine.jsonl`.
  - **SCD Type 2 (`patients`, `billing`):** reuses `cdc.initialize_snapshot()` for baseline initialization and `recovery.run_cdc_batch()` + `cdc.apply_event()` for incremental changes, with decimal normalization for billing comparisons and event-hashed checkpoint IDs to prevent collisions on retry.
  - **Type 1 (`clinics`, `appointments`, `visits`, `payments`):** idempotent Delta `MERGE` with lineage columns (`batch_id`, `ingestion_time`, `source_file`, `silver_processed_at`), `inner` lineage join, null-safe data-change predicates (avoids unnecessary Delta commits and `silver_processed_at` churn on reruns), and monotonic `updated_at` guard on `appointments`.
  - Atomic manifest writes via `recovery.save_manifest()`, clearly separating execution `status` (`SUCCESS`/`FAILED`) from `quality_gate` (`PASS`/`BLOCK`) and `gold_allowed`.
  - Records `cdc_checkpoint_path` and preserves `quality_gate` / artifact paths on post-validation failure.
- Minimal audit fixes to existing modules:
  - [`src/cdc_quality_recovery/quality.py`](../src/cdc_quality_recovery/quality.py): added optional backward-compatible `seed_accepted_keys` so partial incremental batches validate foreign keys against existing Silver parent keys.
  - [`src/cdc_quality_recovery/integration.py`](../src/cdc_quality_recovery/integration.py): reports `CRITICAL_DATA_QUALITY_FAILURE` instead of mislabeling `quality_gate == "BLOCK"` as `CDC_BATCH_FAILED`.
- Tests: [`tests/cdc_quality_recovery/test_silver.py`](../tests/cdc_quality_recovery/test_silver.py) (10 test cases).

### 2.5 Gold Delta Layer, Reconciliation & Gated Publication (Current Branch)
- [`src/gold/__init__.py`](../src/gold/__init__.py) and [`src/gold/publish.py`](../src/gold/publish.py)
  - Reads active records from all six Silver Delta tables (`cdc.current_view()` for `patients` and `billing`).
  - Produces **6 typed core tables** (`clinics`, `patients`, `appointments`, `visits`, `billing`, `payments`) with proper `IntegerType`, `DateType`, `TimestampType`, and `DecimalType(12,2)` schemas.
  - Enforces privacy on Gold `patients`: **`full_name` and `date_of_birth` are strictly excluded**.
  - Produces **7 curated analytics marts**: `clinic_performance`, `appointment_summary`, `visit_summary`, `monthly_revenue`, `payment_collection_summary`, `clinic_revenue`, `payment_status_summary`.
  - Stages Gold tables in a temporary directory, reconciles Silver manifest vs. Delta counts, reconciles Gold vs. Silver row counts and exact `Decimal` financial totals, verifies the privacy invariant, and evaluates both `publication_gate.evaluate_publication_gate()` and `integration.evaluate_combined_gate()`.
  - Publishes to `data/gold/delta/` **only when `publish_allowed` is `true`**. Writes batch-specific JSON manifests under `reports/reconciliation/` and `reports/gold/`.
- Tests: [`tests/test_gold.py`](../tests/test_gold.py).

### 2.6 Gold-to-MySQL Loader (Current Branch)
- [`src/database/loader.py`](../src/database/loader.py)
  - Reuses `database/schema.sql`, `sql/analytics.sql`, and `src/database/connection.py` (reads credentials from `DB_*` or `MYSQL_*` environment variables; zero hardcoded secrets).
  - Refuses unapproved Gold manifests (`status != "SUCCESS"` or `publish_allowed is not True`).
  - Reads Delta Lake Parquet snapshots directly via PyArrow (no Spark session required at load time).
  - Maps Gold privacy-safe `patients` to MySQL schema safely (populates `NOT NULL full_name` with non-PII token `REDACTED_<patient_id>`, `date_of_birth = NULL`).
  - Loads all six tables in strict foreign-key order (`clinics` → `patients` → `appointments` → `visits` → `billing` → `payments`) inside a transaction using `ON DUPLICATE KEY UPDATE` for safe idempotent reruns.
  - Verifies loaded row counts and all seven MySQL analytical views.
  - CLI entry point: `.venv/bin/python -m src.database.loader`.
- Tests: [`tests/test_mysql_loader.py`](../tests/test_mysql_loader.py) (mocked SQLAlchemy engine; live MySQL test pending server/credentials).

### 2.7 Streamlit Analytics Dashboard (Current Branch)
- [`dashboard/data_access.py`](../dashboard/data_access.py): live SQLAlchemy data-access layer enforcing the 7-view allow-list, raising `DashboardDataError` on connectivity failures (no hardcoded KPIs or mock fallbacks).
- [`dashboard/app.py`](../dashboard/app.py): Executive KPI overview (active patients, clinics, appointments, visits, net revenue, collected, outstanding, monthly revenue & top clinics charts).
- [`dashboard/pages/1_Patients_and_Clinics.py`](../dashboard/pages/1_Patients_and_Clinics.py): privacy-safe patient distribution and clinic performance comparisons with city/clinic/source/date filters.
- [`dashboard/pages/2_Appointments_and_Visits.py`](../dashboard/pages/2_Appointments_and_Visits.py): appointment status, booking channel, and clinic appointment-to-visit conversion with filters.
- [`dashboard/pages/3_Revenue_and_Collections.py`](../dashboard/pages/3_Revenue_and_Collections.py): monthly gross/discount/net revenue, clinic revenue comparison, payment status breakdown, and bill-level collection table with date/clinic/status filters.
- Tests: [`tests/test_dashboard.py`](../tests/test_dashboard.py).

### 2.8 End-to-End Orchestration (Current Branch)
- [`src/orchestration/pipeline.py`](../src/orchestration/pipeline.py)
  - Sequence: `Ingestion (optional --run-ingestion)` → `Bronze Delta` → `Silver Delta (quality + CDC/SCD2)` → `Gold staging + reconciliation + publication gate` → `Gold Delta` → `MySQL loading (optional --skip-mysql)` → `Dashboard availability`.
  - Halts Gold publication and MySQL loading immediately if any gate returns `BLOCKED`.
  - Saves execution summary to `reports/pipeline_runs/pipeline_<batch_id>.json`.
- Tests: [`tests/test_pipeline.py`](../tests/test_pipeline.py).

---

## 3. Verified Data & Reconciliation Results

**Baseline Batch ID:** `6c92f6e3378040b1b63f573920828f3e`

### 3.1 Medallion Record Counts
| Dataset | Bronze Delta | Silver Active | Silver History | Gold Core | Mode | Quality Gate |
|---|---:|---:|---:|---:|---|---|
| `patients` | 5,000 | 5,000 | 5,000 | 5,000 | SCD2 | PASS (PII excluded in Gold) |
| `clinics` | 25 | 25 | 25 | 25 | TYPE1 | PASS |
| `appointments` | 15,000 | 15,000 | 15,000 | 15,000 | TYPE1 | PASS |
| `visits` | 10,000 | 10,000 | 10,000 | 10,000 | TYPE1 | PASS |
| `billing` | 8,000 | 8,000 | 8,000 | 8,000 | SCD2 | PASS |
| `payments` | 6,000 | 6,000 | 6,000 | 6,000 | TYPE1 | PASS |
| **Total** | **44,025** | **44,025** | **44,025** | **44,025** | — | **PASS (0 rejects)** |

### 3.2 Gold Analytics Marts Published (`data/gold/delta/`)
| Analytics Table | Row Count |
|---|---:|
| `clinic_performance` | 25 |
| `appointment_summary` | 16 |
| `visit_summary` | 3 |
| `monthly_revenue` | 13 |
| `payment_collection_summary` | 8,000 |
| `clinic_revenue` | 25 |
| `payment_status_summary` | 3 |

### 3.3 Financial Reconciliation (Silver vs. Gold)
| Dataset | Metric | Silver Total | Gold Total | Difference | Status |
|---|---|---:|---:|---:|---|
| `billing` | `gross_amount` | `102,502,895.00` | `102,502,895.00` | `0.00` | PASSED |
| `billing` | `discount_amount` | `7,667,185.60` | `7,667,185.60` | `0.00` | PASSED |
| `billing` | `net_amount` | `94,835,709.40` | `94,835,709.40` | `0.00` | PASSED |
| `payments` | `payment_amount` | `53,003,900.27` | `53,003,900.27` | `0.00` | PASSED |

### 3.4 Publication Gate Decision
- `reports/reconciliation/silver_reconciliation_6c92f6e3378040b1b63f573920828f3e.json`: **`PASSED`**
- `reports/reconciliation/gold_reconciliation_6c92f6e3378040b1b63f573920828f3e.json`: **`PASSED`** (`privacy_check.status: PASSED`, `exposed_pii_columns: []`)
- `reports/reconciliation/publication_gate_6c92f6e3378040b1b63f573920828f3e.json`: **`APPROVED` / `READY`** (`publish_allowed: true`, `blocking_reasons: []`, `pending_checks: []`)

---

## 4. Testing & Verification Status

| Suite / Check | Status | Details |
|---|---|---|
| Baseline repository tests (`pytest tests/ -q` pre-Gold) | **Verified** | 135 passed, 0 failed (3 pre-existing warnings in `src/ingestion/ingest.py:123`) |
| Combined suite including initial `test_silver.py` (7 tests) | **Verified** | 142 passed, 0 failed (`344.35s`) |
| Bronze → Silver full baseline + idempotent rerun | **Verified** | 44,025/44,025 accepted, 0 rejects, `NO_CHANGES` on rerun |
| Gold publication on full baseline (`python -m src.gold.publish`) | **Verified** | 13/13 Delta tables published, all financial diffs `0.00`, gate `READY` |
| PyArrow Gold → MySQL mapping on real Gold tables | **Verified** | All 6 core tables (44,025 rows) mapped cleanly with `REDACTED_*` patient names |
| `tests/test_mysql_loader.py` & `tests/test_dashboard.py` | **Verified (mocked)** | 6 passed, 0 failed (`2.00s`); live MySQL server/credentials unavailable in this environment |
| Full combined suite after adding Phases 1–6 tests | **Pending rerun** | Earlier run was cancelled mid-execution after hitting 1 failure (`F`) at test ~83 (cause not yet inspected); re-run required before merging |
| Live MySQL DDL/upsert/view execution & Streamlit browser run | **Pending environment** | Requires running MySQL server and `.env` credentials |

---

## 5. Execution Commands

```bash
# 1. Run Bronze -> Silver -> Gold -> (optional MySQL) end-to-end
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m src.orchestration.pipeline --skip-mysql

# 2. Or run individual stages
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m src.cdc_quality_recovery.bronze
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m src.cdc_quality_recovery.silver
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m src.gold.publish

# 3. Load approved Gold data into MySQL (requires running MySQL + .env)
.venv/bin/python -m src.database.loader

# 4. Launch the Streamlit analytics dashboard
.venv/bin/streamlit run dashboard/app.py

# 5. Run the automated test suite
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m pytest tests/ -q
```

---

## 6. Known Limitations & Final Handover Items

1. **Live MySQL integration:** MySQL server and `.env` credentials are not provisioned in the current WSL container; `src/database/loader.py` and `dashboard/` are fully implemented and unit-tested with mocked SQLAlchemy engines and need one live verification run where MySQL is installed.
2. **Full regression rerun:** Re-run `SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m pytest tests/ -q` to diagnose and resolve the single failure observed before the previous run was cancelled.
3. **Incremental batch execution:** `data/incremental/` (15 patients, 15 appointments, 5 billing corrections) is ready for end-to-end incremental ingestion once the baseline PR is merged.
4. **Local RBAC & cloud deployment:** Azure services are represented via documented local equivalents (no cloud resources deployed); production RBAC is simulated through privacy-safe projections (`analytics_patient_view` and Gold `patients`).
