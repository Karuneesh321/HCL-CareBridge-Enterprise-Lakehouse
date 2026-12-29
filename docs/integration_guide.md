# CareBridge Integration Guide

## 1. GitHub Branch

Repository: https://github.com/Karuneesh321/HCL-CareBridge-Enterprise-Lakehouse

Branch: `feature/ingestion-reconciliation`

## 2. Execution Commands

```bash
python src/data_generation/generate_datasets.py
python src/data_generation/generate_incremental.py
python src/ingestion/ingest.py
python src/ingestion/ingest.py --source-root data/incremental
python -m src.reconciliation.reconcile_ingestion
python -m src.reconciliation.quality_scorecard
python -m src.reconciliation.publication_gate
python -m src.reconciliation.billing_impact
```

Dataset generation and ingestion commands are intended for fresh execution environments. Existing committed outputs and watermarks should be preserved when validating previously generated batches.

## 3. Bronze Integration

Bronze directory structure:

```text
data/bronze/
  source=<dataset>/
    ingest_date=<date>/
      batch_id=<batch_id>/
```

Each batch directory contains the original source file, processed ingestion file and metadata.

Downstream consumers must use the `bronze_path` field from successful batch manifests rather than reading all CSV files recursively. This prevents accidental ingestion of original source copies or failed batch outputs.

Batch manifests are available under `reports/ingestion/`.

## 4. PySpark Integration

The PySpark pipeline should consume successful Bronze batch outputs and perform:

- Schema enforcement.
- Data cleansing and transformation.
- Deduplication.
- CDC processing.
- Silver layer creation.
- Gold layer preparation.

## 5. Data Quality Integration

The preliminary Bronze scorecard provides record counts, null-key counts, duplicate counts and financial validation results.

The downstream data quality module must provide actual accepted, rejected, quarantined and late-arriving record counts.

## 6. Gold Publication Gate

Import the publication gate:

```python
from src.reconciliation.publication_gate import (
    evaluate_publication_gate
)
```

Pass the relevant batch manifest and actual downstream validation results:

```python
result = evaluate_publication_gate(
    batch,
    downstream_checks
)

if not result["publish_allowed"]:
    raise RuntimeError(
        "Gold publication is not approved"
    )
```

Required downstream checks:

- `silver_reconciliation`
- `critical_quality`
- `gold_reconciliation`

Gold reconciliation should validate staged Gold output before publication. All three checks must genuinely pass before publishing.

## 7. Dashboard Integration

The following reports are available for dashboard development:

- `reports/quality_scorecard/dataset_quality_scorecard.csv`
- `reports/quality_scorecard/batch_quality_scorecard.csv`
- `reports/reconciliation/count_reconciliation.csv`
- `reports/reconciliation/financial_reconciliation.csv`
- `reports/reconciliation/billing_impact_summary.json`
- `reports/reconciliation/publication_gate.json`

## 8. Integration Status

Independent ingestion and reconciliation modules are available. End-to-end Silver and Gold reconciliation, CDC integration and publication enforcement require final team validation.
