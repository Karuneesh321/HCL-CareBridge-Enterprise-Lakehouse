# CareBridge – System Architecture

**HCL Hackathon – Day 08 | Enterprise Lakehouse & Healthcare Analytics Platform**

> Local-equivalent medallion lakehouse mirroring an Azure Data Engineering architecture (ADLS Gen2, ADF, Azure Databricks, Delta Lake, Azure SQL, Entra ID/RBAC, Azure Monitor).

---

## 1. End-to-End System Architecture

```mermaid
flowchart TB
    subgraph SRC["1. Data Sources (Synthetic Healthcare Data)"]
        S1["patients.csv (5,000)"]
        S2["clinics.csv (25)"]
        S3["appointments.csv (15,000)"]
        S4["visits.csv (10,000)"]
        S5["billing.csv (8,000)"]
        S6["payments.csv (6,000)"]
        S7["data/incremental/*.csv & CDC Events"]
    end

    subgraph ING["2. Ingestion & Batch Contract"]
        I1["src/ingestion/ingest.py\n(Watermark + Checksum + Retry)"]
        I2["reports/ingestion/batch_*.json\n& watermarks.json"]
        I3["src/cdc_quality_recovery/batch_adapter.py\n(Path Safety & Manifest Validation)"]
    end

    subgraph BRZ["3. Bronze Layer (Raw Immutable History)"]
        B1["data/bronze/source=*/ingest_date=*/batch_id=*"]
        B2["src/cdc_quality_recovery/bronze.py\n(Preflight + Delta MERGE)"]
        B3[("data/bronze/delta/*\n(6 Raw Delta Tables)")]
    end

    subgraph SLV["4. Silver Layer (Validated, Conformed & Historical)"]
        Q1["src/cdc_quality_recovery/quality.py\n(Schema, FK, Date, Money & Dedup)"]
        Q2["data/quarantine/<batch_id>/quarantine.jsonl"]
        Q3["reports/quality/<batch_id>/quality_summary.json"]
        C1["src/cdc_quality_recovery/cdc.py & recovery.py\n(SCD Type 2 + Checkpoints)"]
        SV1["src/cdc_quality_recovery/silver.py\n(SCD2 + Monotonic Type 1 MERGE)"]
        SV2[("data/silver/delta/*\n(6 Validated Delta Tables)")]
    end

    subgraph GATE["5. Reconciliation & Publication Gate"]
        R1["src/reconciliation/reconcile_ingestion.py\n& publication_gate.py"]
        R2["src/cdc_quality_recovery/integration.py\n(evaluate_combined_gate)"]
        R3["reports/reconciliation/\nsilver_reconciliation_*.json\ngold_reconciliation_*.json\npublication_gate_*.json"]
        GDEC{"publish_allowed\n== true ?"}
    end

    subgraph GLD["6. Gold Layer (Typed Curated Analytics)"]
        GP["src/gold/publish.py\n(Stage -> Reconcile -> Gate -> Publish)"]
        GC[("data/gold/delta/* Core\n(6 Typed Tables; PII Excluded)")]
        GA[("data/gold/delta/* Analytics\n(7 Curated Marts)")]
    end

    subgraph SRV["7. Serving Layer (MySQL)"]
        M1["src/database/loader.py\n(FK-Order Transactional Upsert)"]
        M2["database/schema.sql\n(6 Relational Tables)"]
        M3["sql/analytics.sql\n(7 Analytical Views)"]
    end

    subgraph BI["8. Consumption & Monitoring"]
        D1["dashboard/app.py\n(Executive KPIs)"]
        D2["dashboard/pages/*\n(Patients, Clinics, Visits, Revenue)"]
        O1["src/orchestration/pipeline.py\n& reports/pipeline_runs/*"]
    end

    SRC --> I1 --> I2 --> I3
    I1 --> B1 --> B2 --> B3
    I3 --> B2
    B3 --> SV1
    SV1 --> Q1
    Q1 -->|Rejected / Warnings| Q2
    Q1 -->|Scorecard| Q3
    Q1 -->|Accepted Rows| C1
    SV1 --> C1 --> SV2
    SV2 --> GP
    Q3 --> R2
    I2 --> R1
    GP --> R1 & R2 --> R3 --> GDEC
    GDEC -->|No: BLOCKED| STOP["Halt Publication\n& MySQL Load"]
    GDEC -->|Yes: READY| GC & GA
    GC --> M1 --> M2 --> M3
    M3 --> D1 & D2
    O1 -. orchestrates .-> I1 & B2 & SV1 & GP & M1
```

---

## 2. Azure-to-Local Technology Mapping

| Azure Service | Local Implementation | Repository Location |
|---|---|---|
| Azure Data Lake Storage Gen2 | Local structured Delta/CSV directories | `data/bronze/`, `data/silver/`, `data/gold/`, `data/quarantine/` |
| Azure Data Factory | Python orchestration & watermark loading | `src/ingestion/ingest.py`, `src/orchestration/pipeline.py` |
| Azure Databricks | Local PySpark 3.5.6 | `src/cdc_quality_recovery/spark_session.py` |
| Delta Lake | Delta Lake 3.3.2 ACID tables & `MERGE` | `data/*/delta/*` |
| Azure SQL Database | MySQL (SQLAlchemy + PyMySQL) | `database/schema.sql`, `sql/analytics.sql`, `src/database/` |
| Microsoft Entra ID / RBAC | Privacy-safe projections (no PII in analytics) | `recovery.analytics_patient_view`, Gold `patients`, `analytics_patient_view` |
| Azure Monitor / Log Analytics | JSON manifests, scorecards & checkpoints | `reports/*` |
| Azure Key Vault | `.env` / environment variables (no hardcoded secrets) | `.env.example`, `src/database/connection.py`, `src/database/loader.py` |
| Power BI / Analytics App | Streamlit multi-page dashboard | `dashboard/app.py`, `dashboard/pages/` |

---

## 3. Medallion Layer Architecture

| Layer | Purpose | Storage Format | Key Guarantees |
|---|---|---|---|
| **Bronze** | Raw ingestion capture & replayability | CSV + Delta Lake (`StringType`) | Original rows preserved; `(primary_key, batch_id)` idempotent `MERGE`; full ingestion metadata (`batch_id`, `ingestion_time`, `source_file`) |
| **Silver** | Cleansed, deduplicated, validated & historical | Delta Lake (`StringType` + SCD2/lineage cols) | Quality policy enforcement (`config/cdc_quality_policy.json`); quarantine logging; cross-batch parent FK seeding; SCD Type 2 for `patients` & `billing`; monotonic data-changed Type 1 `MERGE` for `clinics`, `appointments`, `visits`, `payments` |
| **Gold** | Typed, privacy-safe, analytics-ready datasets | Delta Lake (typed SQL schemas) | `IntegerType`, `DateType`, `TimestampType`, `DecimalType(12,2)/(18,2)`; `full_name` & `date_of_birth` stripped from Gold `patients`; published **only** after staging reconciliation and gate approval |
| **Serving (MySQL)** | Relational serving & BI views | MySQL 6 tables + 7 views | FK-safe insertion order; transactional `ON DUPLICATE KEY UPDATE`; row-count and view verification; zero direct access to Bronze/Silver from dashboard |

---

## 4. CDC, SCD Type 2 & Failure Recovery Flow

```mermaid
sequenceDiagram
    participant B as Bronze Delta
    participant S as silver.py
    participant Q as quality.py
    participant C as cdc.py (SCD2)
    participant R as recovery.py
    participant D as Delta Table

    S->>D: Preflight check (schema, batch counts)
    S->>Q: validate_batch(bronze_slice, seed_accepted_keys)
    Q-->>S: validated CSVs, quality_summary.json, quarantine.jsonl
    alt SCD2 Entity (patients, billing)
        S->>C: initialize_snapshot() (first load)
        S->>R: run_cdc_batch(delta_events, checkpoint_id)
        loop Each Event
            R->>C: apply_event(event)
            C->>D: Atomic Delta MERGE (expire old, insert new)
            R->>R: Save fsync'd checkpoint JSON
        end
    else Type 1 Entity (clinics, appointments, visits, payments)
        S->>D: Delta MERGE (data-change & monotonic updated_at guard)
    end
    S->>R: save_manifest(silver_<batch_id>.json)
```

---

## 5. Publication Gate & Quality Control

Gold publication follows a **stage → reconcile → gate → publish** pattern so bad data can never overwrite trusted analytics:

1. **Silver Reconciliation:** Compares actual Silver Delta active counts against `reports/silver/silver_<batch_id>.json`.
2. **Gold Reconciliation:** Compares staged Gold core tables against Silver active tables for:
   - Row counts across all 6 datasets (`difference == 0`).
   - Exact `Decimal` financial totals for `billing` (`gross_amount`, `discount_amount`, `net_amount`) and `payments` (`payment_amount`) (`difference == 0.00`).
   - Privacy check confirming `full_name` and `date_of_birth` are absent from Gold `patients`.
3. **Combined Gate Evaluation:** Evaluates ingestion gate, critical quality status (`quality_summary.gold_allowed`), Silver/Gold reconciliation, and CDC status (`load_type=INCREMENTAL`).
4. **Enforcement:** Only when `publish_allowed == true` does `src/gold/publish.py` commit to `data/gold/delta/`, and only approved Gold manifests are accepted by `src/database/loader.py`.

---

## 6. Serving Layer Schema & Analytics Views

```mermaid
erDiagram
    CLINICS ||--o{ APPOINTMENTS : "hosts"
    CLINICS ||--o{ VISITS : "handles"
    PATIENTS ||--o{ APPOINTMENTS : "books"
    PATIENTS ||--o{ VISITS : "attends"
    APPOINTMENTS ||--o{ VISITS : "converts_to"
    VISITS ||--o{ BILLING : "generates"
    BILLING ||--o{ PAYMENTS : "receives"

    CLINICS {
        varchar clinic_id PK
        varchar clinic_name
        varchar city
        varchar region
        tinyint active_flag
    }
    PATIENTS {
        varchar patient_id PK
        varchar full_name
        date date_of_birth
        varchar city
        date registration_date
        varchar source_system
        datetime updated_at
    }
    APPOINTMENTS {
        varchar appointment_id PK
        varchar patient_id FK
        varchar clinic_id FK
        datetime appointment_datetime
        varchar appointment_status
        varchar booking_channel
        datetime updated_at
    }
    VISITS {
        varchar visit_id PK
        varchar appointment_id FK
        varchar patient_id FK
        varchar clinic_id FK
        datetime visit_datetime
        varchar visit_type
        varchar visit_status
    }
    BILLING {
        varchar bill_id PK
        varchar visit_id FK
        date bill_date
        decimal gross_amount
        decimal discount_amount
        decimal net_amount
        varchar bill_status
        datetime updated_at
    }
    PAYMENTS {
        varchar payment_id PK
        varchar bill_id FK
        datetime payment_datetime
        decimal payment_amount
        varchar payment_status
        varchar payment_reference
    }
```

### Seven Analytical Views (`sql/analytics.sql`)
1. `analytics_patient_view` — privacy-safe patient attributes (excludes `full_name`, `date_of_birth`).
2. `clinic_performance` — distinct appointments and visits per clinic.
3. `appointment_summary` — appointment counts by status and booking channel.
4. `monthly_revenue` — monthly bills, gross, discount, and net revenue.
5. `payment_collection_summary` — bill-level net amount, successful payments, and outstanding balance.
6. `clinic_revenue` — total bills and net revenue per clinic.
7. `payment_status_summary` — payment counts and amounts by payment status.

---

## 7. Security, Privacy & Governance

- **Synthetic data only:** no real patient records or production credentials exist in the repository.
- **PII minimization:**
  - Gold `patients` Delta table strictly omits `full_name` and `date_of_birth` (verified automatically by the Gold privacy gate).
  - MySQL loader maps privacy-safe Gold `patients` using non-PII synthetic tokens (`REDACTED_<patient_id>`) and `NULL` DOB unless restricted PII loading is explicitly implemented.
  - Dashboard queries only `analytics_patient_view` and aggregate views — never raw `patients` tables.
- **Secrets management:** database credentials are loaded exclusively from environment variables (`DB_*` / `MYSQL_*` via `.env`).
- **Path safety:** Bronze and Silver adapters reject absolute paths, `..` traversal, and symlinks escaping the repository root.

---

## 8. Repository Layout

```text
HCL-CareBridge-Enterprise-Lakehouse/
├── config/
│   └── cdc_quality_policy.json
├── dashboard/
│   ├── app.py
│   ├── data_access.py
│   └── pages/
│       ├── 1_Patients_and_Clinics.py
│       ├── 2_Appointments_and_Visits.py
│       └── 3_Revenue_and_Collections.py
├── data/
│   ├── source/               # Synthetic baseline CSVs (44,025 rows)
│   ├── incremental/          # Incremental delta CSVs
│   ├── bronze/delta/         # 6 Raw Delta Bronze tables
│   ├── silver/delta/         # 6 Validated Silver Delta tables (SCD2 + Type 1)
│   ├── gold/delta/           # 6 Core + 7 Analytics Gold Delta tables
│   └── quarantine/<batch>/   # Rejected / duplicate records (JSONL)
├── database/
│   └── schema.sql            # 6 MySQL relational tables
├── docs/
│   ├── architecture.md
│   ├── Karunesh_report.md
│   ├── cdc_quality_recovery.md
│   ├── ingestion_reconciliation.md
│   └── integration_guide.md
├── reports/
│   ├── ingestion/            # Batch manifests & watermarks
│   ├── bronze/               # Bronze Delta processing manifests
│   ├── silver/               # Silver Delta processing manifests
│   ├── gold/                 # Gold publication manifests
│   ├── quality/              # Batch quality summaries
│   ├── reconciliation/       # Silver/Gold reconciliation & publication gate JSONs
│   └── pipeline_runs/        # End-to-end orchestration & CDC checkpoints
├── sql/
│   └── analytics.sql         # 7 MySQL analytical views
├── src/
│   ├── ingestion/ingest.py
│   ├── cdc_quality_recovery/ # batch_adapter, bronze, silver, cdc, quality, recovery, integration
│   ├── reconciliation/       # reconcile_ingestion, quality_scorecard, billing_impact, publication_gate
│   ├── gold/publish.py       # Gold Delta staging, reconciliation & gated publish
│   ├── database/             # connection.py, loader.py
│   └── orchestration/        # pipeline.py
└── tests/                    # Automated unit & integration test suites
```
