# CareBridge – Enterprise Lakehouse & Healthcare Analytics Platform

<p align="center">
  <strong>HCL Hackathon – Day 08 | Azure Data Engineering</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12-blue?logo=python" />
  <img src="https://img.shields.io/badge/PySpark-Data%20Processing-orange?logo=apachespark" />
  <img src="https://img.shields.io/badge/Delta%20Lake-Lakehouse-blue" />
  <img src="https://img.shields.io/badge/MySQL-Database-blue?logo=mysql" />
  <img src="https://img.shields.io/badge/Streamlit-Dashboard-red?logo=streamlit" />
  <img src="https://img.shields.io/badge/GitHub-Actions-black?logo=githubactions" />
</p>

## 1. Project Overview

CareBridge is an enterprise-style healthcare data engineering and analytics platform developed as part of the HCL Day 08 Azure Data Engineering Hackathon.

The project simulates a healthcare network consisting of multiple clinics and diagnostic centres that generate operational data across patients, appointments, visits, billing, payments and clinic management.

The objective is to build a reliable and scalable lakehouse solution that integrates multiple data sources, processes incremental changes, maintains historical records, enforces data quality and publishes trusted business analytics.

Due to the unavailability of an Azure subscription, this project follows the local-equivalent implementation approach explicitly permitted in the hackathon instructions.

The solution maps Azure services to locally executable technologies while preserving the core data engineering functionality.

## 2. Business Problem

Healthcare facilities generate data through different operational systems, resulting in several challenges:

- Inconsistent column names, timestamps and status codes across systems.
- Duplicate patient and appointment records.
- Late-arriving billing corrections.
- Incremental data changes and conflicting updates.
- Difficulty maintaining historical patient and clinic information.
- Financial inconsistencies between billing and payment records.
- Lack of reliable source-to-target reconciliation.
- Sensitive patient information requiring restricted access.

CareBridge addresses these challenges through a structured lakehouse architecture and automated data processing.

## 3. Project Objectives

- Integrate multiple healthcare datasets through reusable ingestion pipelines.
- Establish Bronze, Silver and Gold data layers.
- Implement PySpark-based data transformations and standardization.
- Support incremental loading and Change Data Capture (CDC).
- Implement Slowly Changing Dimension Type 2 (SCD Type 2).
- Maintain data quality rules and rejected-record quarantine.
- Perform source-to-target reconciliation.
- Handle pipeline failures and safe recovery.
- Publish curated analytical data into MySQL.
- Develop an interactive Streamlit dashboard.
- Demonstrate historical analytics and operational performance metrics.

## 4. Technology Stack

| Technology     | Purpose                                         |
| -------------- | ----------------------------------------------- |
| Python         | Data ingestion and pipeline orchestration       |
| PySpark        | Distributed data processing and transformations |
| Delta Lake     | Lakehouse tables, MERGE and historical versions |
| MySQL          | Relational storage and analytical queries       |
| Streamlit      | Interactive analytics and monitoring dashboard  |
| Pandas         | Supporting data manipulation                    |
| GitHub         | Source control and collaboration                |
| GitHub Actions | Automated testing and CI                        |
| JSON           | Pipeline configuration and CDC events           |

## 5. Azure-to-Local Technology Mapping

The following mapping represents the proposed Azure architecture and its local implementation.

| Azure Service                 | Local Equivalent                               |
| ----------------------------- | ---------------------------------------------- |
| Azure Data Lake Storage Gen2  | Local structured data storage                  |
| Azure Data Factory            | Python-based ETL orchestration                 |
| Azure Databricks              | Local PySpark                                  |
| Delta Lake                    | Locally configured Delta Lake                  |
| Azure SQL Database            | MySQL                                          |
| Microsoft Entra ID / RBAC     | Simulated role-based access                    |
| Azure Monitor / Log Analytics | Python logging and Streamlit monitoring        |
| Azure Key Vault               | Environment variables and `.env` configuration |

**Deployment status:** The solution is designed for local execution. Azure services are architectural equivalents and are not represented as deployed cloud resources.

## 6. System Architecture

```text
              SYNTHETIC HEALTHCARE DATA
                         |
        ---------------------------------------
        |       |       |       |      |      |
      Patients Appointments Visits Billing Payments Clinics
        ---------------------------------------
                         |
                 PYTHON INGESTION
                         |
              Metadata-Driven Loading
                         |
                  BRONZE LAYER
                  (Raw Data)
                         |
                  PYSPARK ENGINE
                         |
          --------------------------------
          |              |               |
      Cleaning       Deduplication    Standardization
          |              |               |
          --------------------------------
                         |
                  SILVER LAYER
                (Validated Data)
                         |
              CDC + SCD TYPE 2
                         |
              DATA QUALITY GATES
                         |
                  GOLD LAYER
               (Curated Analytics)
                         |
                  MYSQL DATABASE
                         |
                STREAMLIT DASHBOARD
                         |
          --------------------------------
          |              |               |
       Healthcare     Revenue       Data Quality
       Analytics      Analytics     & Monitoring
```

### Lakehouse Layers

**Bronze Layer – Raw Data**

- Preserve original source data.
- Record ingestion timestamps and batch IDs.
- Maintain source identity and processing metadata.
- Support traceability and replay.

**Silver Layer – Validated Data**

- Standardize data types and column names.
- Remove duplicates using deterministic rules.
- Validate business keys and relationships.
- Process CDC events.
- Maintain historical dimensions through SCD Type 2.
- Quarantine invalid records with rejection reasons.

**Gold Layer – Curated Data**

- Publish trusted analytical datasets.
- Generate clinic-level performance metrics.
- Calculate revenue and payment reconciliation.
- Prepare reporting-ready tables for MySQL and Streamlit.

## 7. Source Datasets

The platform uses six synthetic healthcare datasets.

| Dataset          | Description                    |
| ---------------- | ------------------------------ |
| patients.csv     | Synthetic patient information  |
| appointments.csv | Patient appointment records    |
| visits.csv       | Clinic visit information       |
| billing.csv      | Billing and financial records  |
| payments.csv     | Payment transactions           |
| clinics.csv      | Clinic master information      |
| cdc_changes.json | Incremental data change events |

Only synthetic data will be used. No real patient records, credentials or sensitive medical information will be included.

## 8. Key Engineering Capabilities

### Incremental Data Integration

- Metadata-driven ingestion.
- Full and incremental load support.
- Watermark-based extraction.
- Batch tracking and pipeline execution metadata.

### Change Data Capture

- INSERT, UPDATE and DELETE event handling.
- Duplicate event replay protection.
- Out-of-order update handling.
- Deterministic upsert operations.

### Historical Data Management

- SCD Type 2 implementation.
- Effective start and end dates.
- Current-record identification.
- Historical dimension
