# Manufacturing-Production-Quality-Analytics
End-to-end Manufacturing Production & Quality Analytics ETL pipeline using Databricks, PySpark, Delta Lake, Medallion Architecture, and AI/BI.

## Project Overview
A manufacturing company operates multiple factories and production lines. The project automates ingestion, cleaning, validation, analytics generation, orchestration, and dashboard reporting across machine, production, quality inspection, and downtime data.

| Item | Detail |
|---|---|
| Domain | Manufacturing and Production |
| Source | 4 CSV files |
| Platform | Databricks |
| Processing | PySpark |
| Storage | Delta Lake |
| Architecture | Medallion — Bronze, Silver, Gold |
| Pipeline | Lakeflow Spark Declarative Pipelines |
| Orchestration | Databricks Workflows |
| Reporting | Databricks AI/BI Dashboard |

## Business Problem
Operational data is stored in separate files, making it difficult to combine records and report on production output, machine performance, quality, and downtime. Source data may contain missing identifiers, duplicates, invalid quantities, invalid dates, inconsistent values, and implausible time intervals.

The objective is to create a repeatable pipeline that produces reliable manufacturing analytics.

## Objectives
- Ingest four CSV files into Databricks.
- Preserve original source data in the Bronze layer.
- Clean and standardize data in the Silver layer.
- Apply data-quality validation.
- Separate valid and rejected records.
- Create Gold analytics tables.
- Build a Lakeflow Spark Declarative Pipeline.
- Orchestrate processing with Databricks Workflows.
- Build a Databricks AI/BI dashboard.

## Source Data

### machines.csv
Machine master data, including machine identity, factory, production line, machine type, status, installation date, and ideal hourly capacity.

### production.csv
Production records, including production dates and identifiers, machine and product details, shift, operator, planned and run time, downtime, output quantities, and timestamps.

### quality_inspections.csv
Quality inspections, including inspection identity, related production, inspected and good units, defective units, defect type, inspector, and inspection result.

### machine_downtime.csv
Machine downtime events, including identifiers, timestamps, duration, reason, and maintenance requirement.

### Relationships
- `machines.machine_id` → `production.machine_id`
- `production.production_id` → `quality_inspections.production_id`
- `production.production_id` → `machine_downtime.production_id`
- `machines.machine_id` → `machine_downtime.machine_id`

## Environment Setup
| Configuration | Value |
|---|---|
| Catalog | `manufacturing` |
| Target schema | `default` |
| Source volume schema | `manufacturing_schema` |
| Volume | `landing` |
| Landing path | `/Volumes/manufacturing/manufacturing_schema/landing/` |

Create the catalog and schemas, upload the four CSV files to the landing volume, and set `SOURCE_PATH` to the landing path.

## Solution Architecture
The pipeline follows Medallion Architecture:

```text
Source CSV files
      ↓
Bronze: Raw ingestion
      ↓
Silver: Cleansing and validation
      ↓
Gold: Aggregated analytics
      ↓
Databricks AI/BI Dashboard
Bronze Layer
Bronze tables preserve source records before cleaning:

Source file	Target table
machines.csv	bronze_machines
production.csv	bronze_production
quality_inspections.csv	bronze_quality_inspections
machine_downtime.csv	bronze_machine_downtime
Each Bronze table:

Uses Auto Loader with cloudFiles.
Keeps source columns as strings.
Preserves original source values.
Adds ingestion_timestamp.
Adds source_file_name.
Silver Layer
Each source is converted into:

A validated staging table containing all records and validation status.
A valid-records table.
A rejected-records table.
Standardization
Trim text fields.
Convert machine, factory, product, category, defect, and downtime fields to consistent case.
Convert shift names to uppercase.
Normalize maintenance-required values to Booleans.
Validation
Machines
machine_id, machine_name, and factory_id must not be empty.
Installation date must be valid.
Ideal capacity must be non-negative.
machine_id must be unique.
Production
Required identifiers must not be empty.
Production date must be valid.
Units and time values must be non-negative.
Production timestamps must be valid.
Production end must be later than start.
production_id must be unique.
Quality inspections
Required identifiers must not be empty.
Inspection date must be valid.
Inspected units must be greater than zero.
Defective and good units must be non-negative.
Defective units must not exceed inspected units.
Inspected units must equal defective plus good units.
inspection_id must be unique.
Machine downtime
Required identifiers must not be empty.
Timestamps must be valid.
Downtime end must be later than start.
Downtime minutes must be non-negative.
Maintenance-required values must be valid.
downtime_id must be unique.
Silver Tables
Validated	Valid	Rejected
silver_machines_validated	silver_machines	silver_machines_rejected
silver_production_validated	silver_production	silver_production_rejected
silver_quality_inspections_validated	silver_quality_inspections	silver_quality_inspections_rejected
silver_machine_downtime_validated	silver_machine_downtime	silver_machine_downtime_rejected
Gold Layer
Table	Purpose
gold_daily_production	Daily production analysis
gold_machine_performance	Machine performance analysis
gold_quality_analysis	Product quality analysis
gold_downtime_analysis	Machine downtime analysis
Key Metrics
Total production
Ideal production
Output versus ideal percentage
Total production runs
Total run minutes
Total downtime
Defect rate
Good units
Downtime events
Lakeflow SDP Pipeline
The pipeline contains all Bronze, Silver, and Gold definitions. Create a Databricks pipeline targeting:

Catalog: manufacturing
Schema: default
Language: Python
Execution mode: Triggered for initial runs
Lakeflow automatically determines dataset dependencies.

Databricks Workflow
Recommended workflow tasks:

Execute the Lakeflow SDP pipeline.
Run data validation checks.
Confirm successful execution.
The validation task should run only after successful pipeline execution.

Dashboard
Build a Databricks AI/BI dashboard with three pages:

Production Overview
Total units produced
Total ideal units
Output versus ideal percentage
Production trend
Factory, product, and category analysis
Machine Performance
Total units produced
Run minutes
Downtime
Machine and production-line performance
Machine-level output and downtime
Quality and Downtime
Inspected units
Defective units
Good units
Defect rate
Defects by product and defect type
Downtime by reason and machine
Expected Format Assumptions
Date format: yyyy-MM-dd
Timestamp format: yyyy-MM-dd HH:mm:ss
Machine, production, inspection, and downtime keys are unique.
Files are appended to the landing location.
Production and inspections are related through production_id.
Business Questions
How many units were produced?
What was actual output versus ideal production?
Which factory produced the highest output?
Which product category contributed the most?
Which machine produced the most units?
Which machines had the highest downtime?
What was the overall defect rate?
Which defect type occurred most frequently?
Which products had the highest defective units?
What were the major downtime reasons?
How many records were rejected?
How much source data was successfully processed?
