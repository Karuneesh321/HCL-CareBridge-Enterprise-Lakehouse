# CareBridge — Data Quality, CDC and Recovery

## Contributor

Deekshith R

Feature branch: feature/cdc-quality-recovery

## Implementation overview

The module provides record-level healthcare data validation,
quarantine, Delta Lake CDC, SCD Type 2 historical processing,
checkpoint-based recovery and publication gate integration.

The implementation uses synthetic datasets and a reproducible
local PySpark and Delta Lake environment.

## Technology stack

- Python 3.11
- PySpark 3.5.6
- Delta Lake 3.3.2
- Java 17
- Pytest 8.4.2

## Module interfaces

| Module | Responsibility |
|---|---|
| quality.py | Validation, deduplication, quarantine and scorecards |
| cdc.py | Delta MERGE, event ordering, SCD Type 2 and history |
| recovery.py | Batch checkpoints, safe restart and privacy projection |
| integration.py | Combined publication gate |
| spark_session.py | Local Spark and Delta configuration |
| demo.py | Source-scale CDC and financial validation |

## Data quality rules

- Required field and business key validation.
- Date and timestamp validation.
- Patient date-of-birth and registration chronology.
- Referential integrity validation.
- Approved categorical value validation.
- Non-negative financial amount enforcement.
- Gross, discount and net amount reconciliation.
- Deterministic duplicate handling.
- Schema drift detection.
- Record-level quarantine with batch, source and rejection reason.

The categorical policy was derived from the verified synthetic
baseline and should be reviewed before onboarding new valid categories.

Critical failures block publication. Identifiable duplicate deliveries
are quarantined as warnings.

## Baseline validation findings

Original baseline total: 44,025 records.

| Dataset | Total | Accepted | Rejected |
|---|---:|---:|---:|
| Patients | 5000 | 4876 | 124 |
| Clinics | 25 | 25 | 0 |
| Appointments | 15000 | 14591 | 409 |
| Visits | 10000 | 9692 | 308 |
| Billing | 8000 | 7749 | 251 |
| Payments | 6000 | 5814 | 186 |
| Total | 44025 | 42747 | 1278 |

The original baseline contained patient date chronology violations,
resulting in downstream referential-integrity rejections.

The original source datasets were not modified.

A temporary clean development subset of 42,747 records passed all
validation checks with zero rejected records. This is not a corrected
full source baseline.

## CDC event contract

Each event contains:

- entity
- business_key
- operation: INSERT, UPDATE or DELETE
- source_sequence
- event_timestamp
- payload

Patients and billing are supported.

Duplicate event delivery is detected using the stored source sequence
and event hash. Older source sequences cannot overwrite newer state.

Conflicting events sharing the same source sequence are rejected.

## SCD Type 2

Delta MERGE atomically expires the previous version and inserts a new
version using effective_from, effective_to and current_flag.

Historical queries use half-open validity intervals.

Deletes create tombstones. Active reporting excludes deleted records.
The current tombstone remains available for ordering and replay checks.

The implementation assumes a single CDC writer. Retroactive effective
timestamps are rejected rather than silently rewriting history.

## Source-scale validation results

The demonstration used accepted records from the clean development subset.

- Current patient records: 4,876.
- Historical patient records after CDC: 4,877.
- Current billing records: 7,749.
- Applied CDC events: 2.
- Revenue before: INR 91,979,435.75.
- Revenue after: INR 91,979,535.75.
- Revenue adjustment: INR 100.00.
- Patient and billing current-state counts preserved.

Bill BL000001 changed from INR 16,420.75 to INR 16,520.75.
Successful payments remained INR 16,420.75.
The outstanding amount increased from zero to INR 100.

## Failure injection and recovery

| Incident | Coverage |
|---|---|
| INC-01 Watermark failure | Ingestion module ownership; team verification required |
| INC-02 Duplicate CDC | Verified with Delta integration tests |
| INC-03 Out-of-order events | Verified with Delta integration tests |
| INC-04 Schema drift | Verified through renamed source column |
| INC-05 Partial failure | Verified using checkpoint restart |
| INC-06 Financial correction | Verified using source-scale billing changes |

An interrupted CDC batch can be safely replayed. A completed batch
with identical content returns the existing success manifest.

Batch content cannot be changed while reusing the same batch ID.
Recovery metrics describe the current attempt.

## Team integration contract

1. Ingestion supplies a batch manifest and Bronze data.
2. validate_batch produces validated datasets, quarantine and a
   quality_summary.json file.
3. initialize_snapshot creates the initial Delta state.
4. run_cdc_batch applies incremental events and persists a checkpoint.
5. The ingestion publication gate supplies its evaluated result.
6. evaluate_combined_gate combines ingestion, quality, CDC and final
   reconciliation decisions.
7. The Gold publisher must check publish_allowed before writing.
8. analytics_patient_view supplies a reporting projection without
   full_name and date_of_birth.

The same batch ID should be propagated across corresponding pipeline
stages. Full loads can omit a CDC manifest; incremental loads cannot.

The integration adapter is tested using representative ingestion gate
outputs. Wiring into the actual team Gold publisher remains a team
integration responsibility.

## Azure architecture mapping

| Azure service | Local implementation |
|---|---|
| Azure Databricks | Local PySpark |
| Delta Lake | Local Delta Lake tables |
| ADLS Gen2 | Local storage paths |
| Azure Monitor | JSON checkpoints and local execution reports |
| ADF recovery orchestration | Python batch recovery |

No Azure cloud resources were deployed by this module.

Patient identifying fields are excluded from the analytics projection.
Production identity enforcement and Azure RBAC are design and team
integration responsibilities, not deployed security controls.

## Automated testing

- Data quality: 22 tests.
- CDC and SCD Type 2: 2 tests.
- Recovery and publication protection: 5 tests.
- Integration adapter: 9 tests.

Reproduce the complete regression suite:

    SPARK_LOCAL_IP=127.0.0.1 python -m pytest tests/cdc_quality_recovery/ -v -s

Execution reports are stored in reports/cdc_quality_recovery/.

## Remaining team integration

- Verify the corrected full baseline when available.
- Synchronize ingestion and transformation batch identifiers.
- Connect the combined gate to Gold publication.
- Verify ingestion watermark recovery and complete pipeline
  reconciliation with the other team members.

## Corrected full baseline verification

Following the source-data correction on the ingestion feature branch
(commit d3f26cf), the complete baseline was independently revalidated.

- Total records: 44,025
- Accepted records: 44,025
- Rejected records: 0
- Data quality acceptance rate: 100%
- Quality gate: PASS
- Final regression tests: 38/38 passed in 25.83 seconds

The original patient chronology defect and its downstream cascading
rejections were resolved through team coordination.

The record-level validation gate now permits the corrected baseline.
Actual end-to-end Gold publication remains subject to team integration
and final reconciliation.
