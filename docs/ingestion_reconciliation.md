# CareBridge Enterprise Lakehouse
## Data Generation, Ingestion and Reconciliation

### 1. Objective

Develop a reliable, metadata-driven healthcare data ingestion pipeline with incremental processing, audit tracking, financial reconciliation and data quality monitoring.

### 2. Synthetic Dataset Generation

| Dataset | Records |
|---|---:|
| Patients | 5,000 |
| Appointments | 15,000 |
| Visits | 10,000 |
| Billing | 8,000 |
| Payments | 6,000 |
| Clinics | 25 |
| **Total** | **44,025** |

All datasets contain synthetic healthcare information generated using Python, Pandas, NumPy and Faker.

### 3. Technical Implementation

- Configuration-driven ingestion using JSON metadata.
- Full and incremental data loading.
- SHA-256 checksum verification.
- Original source file preservation.
- Batch ID and ingestion timestamp tracking.
- Watermark-based incremental processing.
- Bounded retries and error logging.
- Watermark protection during ingestion failures.
- Source-to-Bronze count and financial reconciliation.
- Dataset and batch-level quality scorecards.
- Gold publication approval mechanism.

### 4. Incremental Processing

The incremental dataset contains:

- 10 new patients and 5 patient updates.
- 10 new appointments and 5 appointment updates.
- 5 billing corrections.

A total of 35 incremental records are generated. Replaying the same incremental input is expected to produce zero additional records.

### 5. Architecture

Synthetic Sources → Metadata Configuration → Ingestion Engine → Bronze Storage → Reconciliation → Quality Scorecard → Downstream Validation → Gold Publication Gate.

### 6. Financial Reconciliation

The reconciliation module validates:

- Gross billing amount.
- Discount amount.
- Net billing amount.
- Payment amount.
- Expected versus actual record counts.
- Revenue changes after billing corrections.

### 7. Generated Reports

- Batch ingestion metadata.
- Watermark tracking report.
- Count reconciliation report.
- Financial reconciliation report.
- Dataset quality scorecard.
- Batch quality scorecard.
- Publication gate report.
- Billing correction impact report.

### 8. Technologies Used

Python, Pandas, NumPy, Faker, Pytest, JSON, CSV, Git, GitHub and Visual Studio Code.

### 9. Deployment Status and Limitations

The ingestion and reconciliation components are implemented using a local simulation of the Azure Lakehouse architecture.

Local source storage represents the landing zone, the ingestion engine represents metadata-driven orchestration, and partitioned Bronze directories represent ADLS Gen2 storage.

Azure deployment and downstream integration are pending validation. The current watermark mechanism uses strictly increasing timestamps; late-arriving records and equal-timestamp updates require additional handling. Final Silver quality metrics and Gold publication enforcement depend on team integration.
