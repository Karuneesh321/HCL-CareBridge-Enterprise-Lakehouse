# CareBridge – Testing and Validation Guide

## 1. Introduction

This document explains the testing and validation procedures followed for the **CareBridge – Enterprise Lakehouse and Healthcare Analytics Platform**.

The purpose of testing is to verify that individual components work correctly, data moves through the Bronze, Silver, and Gold layers reliably, business rules are enforced, and the final analytical data can be prepared for database serving and dashboard visualization.

The project uses Python, PySpark, Delta Lake, MySQL, Streamlit, and Pytest.

Testing covers:

- Python ingestion and pipeline components.
- Bronze, Silver, and Gold data processing.
- Incremental ingestion and watermark management.
- Delta Lake MERGE operations.
- Change Data Capture (CDC) and SCD Type 2.
- Data quality and reconciliation.
- Gold publication validation.
- MySQL integration and data verification.
- Streamlit dashboard functionality.
- Regression testing across integrated components.

---

## 2. Testing Environment

The project was developed and tested using the following local environment.

| Component | Technology |
|---|---|
| Operating System | Ubuntu 24.04 LTS (WSL2) |
| Programming Language | Python 3.12 |
| Java | OpenJDK 17 |
| Data Processing | PySpark 3.5.6 |
| Lakehouse Storage | Delta Lake 3.3.2 |
| Testing Framework | Pytest |
| Database | MySQL |
| Dashboard | Streamlit |
| Version Control | Git and GitHub |

The project uses a Python virtual environment to isolate dependencies.

### 2.1 Activate the virtual environment

Navigate to the project directory:

```bash
cd ~/projects/HCL-CareBridge-Enterprise-Lakehouse
```

Activate the virtual environment:

```bash
source .venv/bin/activate
```

### 2.2 Install project dependencies

Install the dependencies specified in `requirements.txt`:

```bash
pip install -r requirements.txt
```

Verify the Python installation:

```bash
python --version
```

Verify Pytest:

```bash
python -m pytest --version
```

Verify Java:

```bash
java -version
```

---

## 3. Testing Strategy

The project follows a layered testing approach.

| Testing Level | Purpose |
|---|---|
| Unit Testing | Verify individual functions and modules. |
| Integration Testing | Verify communication between pipeline components. |
| Data Validation | Check data types, required fields, relationships, and business rules. |
| Reconciliation Testing | Compare source and target record counts and financial values. |
| Regression Testing | Ensure new changes do not break existing functionality. |
| Dashboard Testing | Verify dashboard components, filters, and data access behaviour. |

Testing is performed at both individual component and integrated pipeline levels.

---

## 4. Unit Testing

Unit testing verifies that individual functions and modules produce the expected results independently.

The project uses Pytest to execute automated test cases.

### Execution command

```bash
python -m pytest -v
```

The `-v` option displays individual test names and their execution results.

Unit tests cover the following functional areas:

**A. Ingestion and Batch Management**

- Verify that source datasets can be identified and processed.
- Validate batch metadata and execution information.
- Check watermark-based incremental processing.
- Verify that already-processed records are not unnecessarily re-ingested.
- Validate ingestion metadata and audit information.

**B. Bronze Layer**

- Verify raw dataset ingestion.
- Check batch identifiers and ingestion metadata.
- Validate Delta Lake table creation.
- Test MERGE operations for incremental records.
- Verify duplicate replay protection.

**C. Silver Layer**

- Validate data cleaning and standardization.
- Check required fields and data types.
- Test duplicate detection and handling.
- Validate parent-child relationships.
- Verify rejected-record quarantine.
- Check historical data handling.

**D. Gold Layer**

- Verify curated dataset publication.
- Validate analytical output structures.
- Check reconciliation results.
- Verify publication gate conditions.
- Ensure invalid or unreconciled data is not incorrectly published.

**E. CDC and SCD Type 2**

- Validate INSERT, UPDATE, and DELETE event processing.
- Check duplicate CDC event handling.
- Verify historical record preservation.
- Validate current-record indicators.
- Check effective dates and historical changes.

**F. Recovery and Reliability**

- Validate watermark and checkpoint handling.
- Check safe recovery after interrupted processing.
- Verify that previously processed data is not duplicated during replay.
- Validate pipeline execution and audit information.

---

## 5. Integration Testing

Integration testing checks whether different modules work correctly when connected.

The CareBridge platform integrates multiple components into one data processing workflow.

### 5.1 End-to-End Data Flow

The expected processing sequence is:

```text
Synthetic Source Datasets
          |
          v
Python Metadata-Driven Ingestion
          |
          v
      Bronze Layer
          |
          v
    PySpark Processing
          |
          v
      Silver Layer
          |
          v
    CDC and SCD Type 2
          |
          v
    Data Quality Checks
          |
          v
       Gold Layer
          |
          v
    MySQL Integration
          |
          v
  Streamlit Dashboard
```

### 5.2 Integration Validation Steps

1. Verify that the six source datasets are available.
2. Execute the ingestion workflow.
3. Confirm that data is written to the Bronze layer.
4. Verify batch metadata and watermark information.
5. Execute Silver transformations.
6. Validate cleaned and standardized records.
7. Verify CDC and SCD Type 2 processing.
8. Execute data quality and reconciliation checks.
9. Publish validated data to the Gold layer.
10. Verify Gold-to-MySQL table mappings.
11. Validate dashboard data-access behaviour.

Each stage should be validated before considering the complete pipeline successful.

---

## 6. Data Quality and Reconciliation Testing

Data quality testing ensures that the platform processes valid and consistent healthcare information.

The following validation areas are included:

| Validation Area | What Is Checked |
|---|---|
| Completeness | Required fields are populated. |
| Uniqueness | Duplicate records are identified and handled. |
| Validity | Values follow expected formats and business rules. |
| Referential Integrity | Patient, clinic, appointment, and visit relationships are valid. |
| Financial Accuracy | Billing and payment values are reconciled. |
| Consistency | Source and target records remain consistent. |
| Quarantine | Invalid records are isolated with rejection information. |

### 6.1 Source-to-Target Reconciliation

The source and processed datasets are compared using record counts and relevant business values.

The following checks are performed:

- Compare source and target record counts.
- Identify missing records.
- Identify unexpected additional records.
- Compare financial totals.
- Verify that invalid records are not included in published data.

A successful reconciliation should show no unexplained differences.

### 6.2 Gold Publication Gate

Before Gold data is published, validation checks are performed.

The publication process verifies:

- Required datasets are available.
- Data quality conditions are satisfied.
- Reconciliation results meet the expected conditions.
- Financial validation is successful.
- Privacy-related checks are satisfied.

The publication gate prevents unvalidated data from being treated as trusted analytical output.

---

## 7. MySQL Integration Testing

MySQL is used as the relational serving layer for the curated Gold data.

The database design includes six main tables:

1. Clinics
2. Patients
3. Appointments
4. Visits
5. Billing
6. Payments

The project also includes analytical SQL views for healthcare and financial reporting.

### Validation Steps

1. Verify database configuration.
2. Confirm that the required database and tables exist.
3. Validate primary-key definitions.
4. Verify Gold-to-MySQL table mappings.
5. Compare source and destination record counts.
6. Validate analytical view definitions.
7. Check that dashboard queries use the expected database objects.

### Important Environment Note

The Gold-to-MySQL mapping and primary-key verification work was completed. However, the local WSL environment encountered a MySQL connection-refused issue because a working MySQL service was not available during the dashboard connection attempt.

Therefore, successful live MySQL connectivity and live dashboard data retrieval should not be claimed until the database service is running and the connection tests pass.

---

## 8. Streamlit Dashboard Testing

The Streamlit dashboard provides an interactive interface for healthcare and financial analytics.

The dashboard includes:

- Executive KPI overview.
- Patient and clinic analytics.
- Appointment and visit analytics.
- Revenue and payment collection analytics.
- Interactive filters.
- Downloadable reports.
- Database error and empty-data handling.

### 8.1 Start the Dashboard

Activate the virtual environment and execute:

```bash
streamlit run dashboard/app.py
```

Open the application in a browser:

```text
http://localhost:8501
```

### 8.2 Dashboard Validation

The following checks are performed:

1. Verify that the application starts successfully.
2. Check that the dashboard layout loads.
3. Verify navigation between dashboard pages.
4. Check the interactive filters.
5. Validate KPI and analytical components.
6. Verify CSV download functionality.
7. Check application behaviour when database data is unavailable.
8. Verify that connection errors are displayed appropriately.
9. Check that patient information is not unnecessarily exposed.

### 8.3 Dashboard Test Results

The dashboard-specific automated tests were reported as:

**3 passed out of 3 tests.**

Dashboard compilation checks also completed successfully.

Live MySQL-backed dashboard data retrieval remained dependent on resolving the local database connectivity issue.

---

## 9. Full Automated Test Execution

The complete automated test suite can be executed using:

```bash
python -m pytest -v
```

For Spark-based tests in WSL, set the local Spark IP:

```bash
export SPARK_LOCAL_IP=127.0.0.1
```

Then execute:

```bash
python -m pytest -v
```

To generate a test report in the terminal:

```bash
python -m pytest -v --tb=short
```

To save the test output:

```bash
python -m pytest -v --tb=short > test-results.txt 2>&1
```

To inspect the saved output:

```bash
cat test-results.txt
```

---

## 10. Observed Test Results

During the latest reported full regression test execution, the following results were observed:

| Result | Count |
|---|---:|
| Passed | 151 |
| Failed | 3 |
| Errors | 3 |
| Total | 157 |
| Execution Time | Approximately 14 minutes 10 seconds |

### 10.1 Successful Tests

The successful tests verified multiple platform components, including:

- Pipeline and data processing functionality.
- Data validation and reconciliation.
- CDC and historical data handling.
- Dashboard-specific functionality.
- Integration-related business rules.

The dashboard-specific automated tests passed independently.

### 10.2 Failed Tests and Errors

The remaining failures and errors were associated with Spark execution problems.

The observed error included:

```text
java.lang.OutOfMemoryError: Java heap space
```

Subsequent Spark operations also encountered gateway connection failures:

```text
Connection refused
```

These errors indicate that the Spark Java process exhausted its available heap memory and that subsequent Python-to-Java communication was interrupted.

They should be treated as environment or execution-resource issues requiring investigation, rather than automatically classifying them as application logic defects.

### 10.3 Recommended Follow-up

Before declaring the full regression suite completely successful:

1. Review the three failed test traces.
2. Review the three error traces.
3. Inspect Spark driver and executor memory settings.
4. Check available WSL memory.
5. Reduce concurrent Spark test execution if necessary.
6. Re-run the affected tests.
7. Re-run the complete suite and confirm the final results.

A full-suite pass should only be reported after all failures and errors have been resolved or otherwise explained and accepted.

---

## 11. Testing Commands Reference

| Purpose | Command |
|---|---|
| Activate virtual environment | `source .venv/bin/activate` |
| Install dependencies | `pip install -r requirements.txt` |
| Check Python version | `python --version` |
| Check Pytest | `python -m pytest --version` |
| Set Spark local IP | `export SPARK_LOCAL_IP=127.0.0.1` |
| Run all tests | `python -m pytest -v` |
| Run with short tracebacks | `python -m pytest -v --tb=short` |
| Save test output | `python -m pytest -v --tb=short > test-results.txt 2>&1` |
| Start dashboard | `streamlit run dashboard/app.py` |

---

## 12. Conclusion

Testing and validation were important parts of the CareBridge development process.

The team implemented and tested individual data engineering components, integrated the Bronze, Silver, and Gold processing layers, validated data quality and reconciliation rules, and developed the MySQL serving and Streamlit dashboard components.

The dashboard-specific tests passed, and the latest full regression run reported 151 passing tests. However, three failures and three errors remained due to Spark memory and gateway issues.

The MySQL live connectivity issue also remained an environment-level limitation during the reported dashboard connection attempt.

The project therefore demonstrates substantial implementation and testing coverage, while clearly identifying the remaining issues that must be addressed before claiming complete end-to-end test success.
