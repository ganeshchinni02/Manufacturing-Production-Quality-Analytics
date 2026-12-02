# 🏭 Manufacturing Production & Quality Analytics
### End-to-End Data Engineering Project Using Databricks

## 📌 Project Overview

The **Manufacturing Production & Quality Analytics** project is an end-to-end Data Engineering solution developed using Databricks, PySpark, and Delta Lake.

The objective of this project is to build an automated data pipeline that collects manufacturing data from multiple CSV files, cleans and validates the records, transforms raw data into business-ready datasets, and generates meaningful insights through interactive dashboards.

The project follows **Medallion Architecture (Bronze, Silver, and Gold)** to organize data processing and improve data quality at each stage.

## 🎯 Business Problem

Manufacturing companies generate operational data related to machines, production activities, quality inspections, and machine downtime.

Managing these datasets separately makes it difficult to monitor production efficiency, identify quality issues, and understand machine performance.

This project addresses these challenges by building a structured data pipeline that supports reliable manufacturing analytics.

## 🎯 Project Objectives

- Ingest four manufacturing CSV files into Databricks.
- Preserve raw source data in the Bronze layer.
- Clean and standardize records in the Silver layer.
- Implement data quality checks and validation rules.
- Separate valid and rejected records.
- Create Gold analytical tables for business reporting.
- Build and execute a Lakeflow Spark Declarative Pipeline.
- Orchestrate pipeline execution using Databricks Workflows.
- Develop an interactive Databricks AI/BI Dashboard.

## 📂 Source Datasets

The project uses four CSV files:

| Dataset | Description |
|---|---|
| `machines.csv` | Machine details, factory information, production lines, and machine status |
| `production.csv` | Production activities, product details, units produced, and running time |
| `quality_inspections.csv` | Inspection details, defective units, and good units |
| `machine_downtime.csv` | Machine downtime duration, reasons, and maintenance requirements |

## 🏗️ Solution Architecture

The project follows the Medallion Architecture to transform raw manufacturing data into analytics-ready datasets.

**Data Flow:**

`CSV Files → Bronze → Silver → Gold → Lakeflow SDP → Databricks Workflows → AI/BI Dashboard`

### 🥉 1. Bronze Layer – Raw Data Ingestion

The Bronze layer stores the original source records before applying any transformations.

**Implementation:**
- Ingested four CSV files using Databricks Auto Loader.
- Used PySpark Structured Streaming with `cloudFiles`.
- Preserved source columns as strings.
- Added `ingestion_timestamp` to track data ingestion.
- Added `source_file_name` to identify source files.
- Stored the ingested data as Delta streaming tables.

**Bronze Tables:**
- `bronze_machines`
- `bronze_production`
- `bronze_quality_inspections`
- `bronze_machine_downtime`

### 🥈 2. Silver Layer – Data Cleaning & Validation

The Silver layer transforms raw records into clean, standardized, and reliable datasets.

**Data Cleaning:**
- Removed unwanted leading and trailing spaces.
- Standardized machine, factory, product, and category names.
- Converted date and timestamp columns into appropriate data types.
- Converted numeric columns into appropriate formats.
- Handled missing and invalid values.
- Identified duplicate business keys.

**Data Validation:**

Implemented validation rules for:
- Missing machine, production, inspection, and downtime identifiers.
- Invalid dates and timestamps.
- Negative production quantities and time values.
- Duplicate machine, production, inspection, and downtime IDs.
- Defective units exceeding inspected units.
- Invalid downtime duration.
- Inconsistent inspection quantities.

**Record Management:**

Records are categorized into:

- **Valid Records:** Records that satisfy the defined validation rules.
- **Rejected Records:** Records that fail validation, with rejection reasons and timestamps.

**Silver Tables:**
- `silver_machines`
- `silver_machines_rejected`
- `silver_production`
- `silver_production_rejected`
- `silver_quality_inspections`
- `silver_quality_inspections_rejected`
- `silver_machine_downtime`
- `silver_machine_downtime_rejected`

### 🥇 3. Gold Layer – Manufacturing Analytics

The Gold layer contains aggregated and business-ready datasets created from validated Silver records.

Four analytical tables were developed:

| Gold Table | Purpose |
|---|---|
| `gold_daily_production` | Daily production and factory-wise analysis |
| `gold_machine_performance` | Machine-level production and performance analysis |
| `gold_quality_analysis` | Product quality and defect analysis |
| `gold_downtime_analysis` | Machine downtime and maintenance analysis |

**Key Metrics:**
- Total Units Produced
- Total Ideal Units
- Output vs Ideal Percentage
- Total Production Runs
- Total Run Minutes
- Total Downtime Minutes
- Total Inspected Units
- Total Defective Units
- Total Good Units
- Defect Rate Percentage

## ⚙️ Pipeline Implementation

### Lakeflow Spark Declarative Pipelines (SDP)

Implemented a Lakeflow Spark Declarative Pipeline to manage the Bronze, Silver, and Gold layers.

- Defined streaming tables for raw data ingestion.
- Created materialized views for data cleansing and analytics.
- Established dependencies between datasets.
- Automated the execution of transformation logic.

### Databricks Workflows

Used Databricks Workflows to orchestrate the pipeline execution.

**Workflow Tasks:**

1. Execute the Lakeflow SDP pipeline.
2. Run data validation checks.
3. Confirm successful pipeline execution.

An optional validation notebook was also designed to check table availability and record counts.

## 📊 AI/BI Dashboard

Developed a manufacturing analytics dashboard using Databricks AI/BI Dashboards with three analytical pages.

### Page 1 – Production Overview

**KPIs:**
- Total Units Produced
- Total Ideal Units
- Output vs Ideal %
- Total Production Runs

**Visualizations:**
- Daily Production Trend
- Factory-wise Production
- Product-wise Production
- Product Category Production

### Page 2 – Machine Performance

**KPIs:**
- Total Machines
- Total Units Produced
- Total Run Minutes
- Total Downtime Minutes

**Visualizations:**
- Machine-wise Production
- Machine Performance Percentage
- Production Line Performance
- Machine-wise Downtime

### Page 3 – Quality & Downtime

**KPIs:**
- Total Inspected Units
- Total Defective Units
- Total Good Units
- Defect Rate %

**Visualizations:**
- Defects by Product
- Defect Type Distribution
- Downtime by Reason
- Machine-wise Downtime

**Dashboard Filters:**
- Production Date
- Factory
- Product Category
- Machine
- Production Line
- Defect Type
- Downtime Reason

## 💡 Key Business Questions Answered

This project helps answer important manufacturing business questions:

1. How many units were produced?
2. How does actual production compare with ideal production?
3. Which factory produced the highest output?
4. Which product category contributes the most production?
5. Which machine has the highest production output?
6. Which machines experience the highest downtime?
7. What is the overall defect rate?
8. Which defect type occurs most frequently?
9. Which products have the highest defective units?
10. What are the major reasons for machine downtime?
11. How many records were rejected during validation?
12. How much source data was successfully processed?

## 🛠️ Tools & Technologies

| Technology | Usage |
|---|---|
| Databricks | Data engineering platform |
| Python | Pipeline development |
| PySpark | Data processing and transformation |
| SQL | Data analysis and validation |
| Delta Lake | Data storage |
| Auto Loader | Incremental file ingestion |
| Lakeflow Spark Declarative Pipelines | Pipeline development |
| Medallion Architecture | Layered data processing |
| Unity Catalog | Data organization and governance |
| Databricks Workflows | Pipeline orchestration |
| AI/BI Dashboards | Data visualization and reporting |

## 📁 Project Structure

Suggested repository organization:

```text
Manufacturing-Production-Quality-Analytics/
│
├── README.md
│
├── data/
│   ├── machines.csv
│   ├── production.csv
│   ├── quality_inspections.csv
│   └── machine_downtime.csv
│
├── notebooks/
│   ├── source_data_profiling
│   └── manufacturing_validation
│
├── pipeline/
│   └── manufacturing_pipeline.py
│
├── dashboard/
│   └── dashboard_screenshots/
│
└── docs/
    └── project_documentation.pdf
```

*Note: Adjust the folder and file names according to your actual GitHub repository.*

## 🚀 Project Setup & Execution

### Step 1: Create Databricks Environment

Create the required catalog, schemas, and landing volume.

```sql
CREATE CATALOG IF NOT EXISTS manufacturing;

CREATE SCHEMA IF NOT EXISTS manufacturing.default;

CREATE SCHEMA IF NOT EXISTS manufacturing.manufacturing_schema;

CREATE VOLUME IF NOT EXISTS
manufacturing.manufacturing_schema.landing;
```

### Step 2: Upload Source Files

Upload all four CSV files into the Databricks Volume:

```text
/Volumes/manufacturing/manufacturing_schema/landing/
```

### Step 3: Build the Pipeline

- Create a Lakeflow Spark Declarative Pipeline.
- Select Python as the pipeline language.
- Configure the target catalog and schema.
- Add the pipeline source file.
- Execute the pipeline.

### Step 4: Configure Workflow

Create a Databricks Workflow to execute the pipeline and run optional validation tasks.

### Step 5: Develop Dashboard

Create an AI/BI Dashboard using the four Gold analytical tables.

## 📈 Data Quality & Validation

Data reconciliation was included to ensure reliable processing.

The expected relationship is:

**Bronze Records = Valid Records + Rejected Records**

Additional checks include:
- Production totals between Silver and Gold.
- Defective and good units between Silver and Gold.
- Downtime totals between Silver and Gold.
- Validation of analytical calculations.

## 🎓 Key Learnings

Through this project, I gained practical experience in:

- Building end-to-end data engineering pipelines.
- Implementing Medallion Architecture.
- Using PySpark for data transformations.
- Ingesting files using Databricks Auto Loader.
- Working with Delta Lake tables.
- Implementing data cleansing and validation.
- Creating valid and rejected datasets.
- Developing Lakeflow Spark Declarative Pipelines.
- Orchestrating tasks using Databricks Workflows.
- Building interactive AI/BI Dashboards.
- Converting manufacturing data into meaningful business insights.

## 🔮 Future Enhancements

- Implement incremental data processing for additional source files.
- Add advanced data quality monitoring.
- Integrate real-time manufacturing data.
- Explore predictive maintenance using machine learning.


⭐ If you find this project useful, feel free to explore the repository and share your feedback!

#Databricks #PySpark #DataEngineering #SQL #DeltaLake #Lakeflow #ManufacturingAnalytics #MedallionArchitecture


