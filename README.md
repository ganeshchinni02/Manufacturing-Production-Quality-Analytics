# Manufacturing-Production-Quality-Analytics
End-to-end Manufacturing Production &amp; Quality Analytics ETL pipeline using Databricks, PySpark, Delta Lake, Medallion Architecture, and AI/BI.
PROJECT 02 · PROJECT DOCUMENTATION
Manufacturing Production & Quality Analytics
End-to-End Data Engineering Project
Databricks · PySpark · Delta Lake · Lakeflow Spark Declarative Pipelines · Medallion Architecture · Databricks Workflows · AI/BI Dashboard
Contents
1. Project Overview
2. Business Problem
3. Objectives and Scope
4. Source Data
5. Solution Architecture
6. Bronze Layer: Raw Ingestion
7. Silver Layer: Cleansing and Validation
8. Gold Layer: Manufacturing Analytics
9. Lakeflow SDP Pipeline Setup
10. Orchestration: Databricks Workflows
11. Dashboard: Manufacturing Analytics
12. Final Deliverables
13. Business Questions to Answer
14. Assumptions and Open Items

1. Project Overview
A manufacturing company operates multiple factories and production lines. It collects information about machines, production activities, quality inspections, and machine downtime in four separate CSV files.
This project builds an automated data pipeline to ingest these files, clean and validate the records, generate manufacturing analytics, orchestrate processing, and deliver the results through a dashboard.
Item
Detail
Domain
Manufacturing and Production
Source
4 CSV files
Platform
Databricks
Processing
PySpark
Storage
Delta Lake
Architecture
Medallion – Bronze, Silver, Gold
Pipeline
Lakeflow Spark Declarative Pipelines
Orchestration
Databricks Workflows
Reporting
Databricks AI/BI Dashboard
Alternative
Power BI


2. Business Problem
The manufacturing company stores its operational data in different files. Production teams manually combine these files to understand production output, machine performance, product quality, and downtime.
The source data can contain quality issues that make reporting unreliable.
Data issue
Business impact
Missing machine or production identifiers
Records cannot be reliably connected
Duplicate production records
Production metrics may be overstated
Inconsistent factory and product information
Reporting becomes unreliable
Invalid production quantities
Production calculations become incorrect
Invalid dates and timestamps
Time-based reporting becomes unreliable
Defective units greater than inspected units
Quality metrics become inaccurate
Invalid downtime duration
Downtime reporting becomes unreliable


The objective is to establish a repeatable data pipeline that prepares reliable records for manufacturing analytics.
3. Objectives and Scope
Objectives
Ingest four CSV files into Databricks.
Preserve original source data in Bronze.
Clean and standardize data in Silver.
Apply practical data-quality validation.
Separate valid and rejected records.
Create Gold analytics tables.
Build a Lakeflow SDP pipeline.
Orchestrate execution using Databricks Workflows.
Build an AI/BI Dashboard.
In scope
Out of scope
Four CSV files
Kafka
Medallion Architecture
Complex CDC
Data cleaning and validation
Advanced quality frameworks
Valid and rejected records
Machine learning
Four Gold analytics tables
Predictive maintenance
Lakeflow SDP
Complex multi-pipeline architecture
Databricks Workflows
External orchestration platforms
AI/BI Dashboard
Advanced real-time monitoring


4. Source Data
The project uses four CSV files.
Dataset :- Manufacturing Dataset
4.1 machines.csv
Machine master information.
Column
Description
machine_id
Unique machine identifier
machine_name
Machine name
factory_id
Factory identifier
factory_name
Factory name
production_line
Production line
machine_type
Machine category
installation_date
Installation date
machine_status
Current machine status
ideal_units_per_hour
Expected production capacity


4.2 production.csv
Production activities.
Column
Description
production_id
Production record identifier
production_date
Production date
machine_id
Machine identifier
product_id
Product identifier
product_name
Product name
product_category
Product category
shift_name
Production shift
operator_id
Operator identifier
planned_minutes
Planned production time
downtime_minutes
Downtime during production
run_minutes
Actual running time
ideal_units
Expected production units
units_produced
Actual production units
production_start
Production start timestamp
production_end
Production end timestamp


4.3 quality_inspections.csv
Quality inspection records.
Column
Description
inspection_id
Inspection identifier
production_id
Related production identifier
inspection_date
Inspection date
inspected_units
Total inspected units
defective_units
Defective units
good_units
Accepted units
defect_type
Defect category
inspector_id
Inspector identifier
inspection_result
Inspection result


4.4 machine_downtime.csv
Machine downtime records.
Column
Description
downtime_id
Downtime identifier
production_id
Related production identifier, where available
machine_id
Machine identifier
downtime_start
Downtime start timestamp
downtime_end
Downtime end timestamp
downtime_minutes
Downtime duration
downtime_reason
Reason for downtime
maintenance_required
Maintenance requirement


4.5 Dataset relationships
machines.machine_id → production.machine_id
production.production_id → quality_inspections.production_id
production.production_id → machine_downtime.production_id
machines.machine_id → machine_downtime.machine_id

Figure 1: Relationships between the four source datasets
A machine can have many production records and downtime records. A production record can have multiple inspection records.
4.6 Databricks environment setup
Target configuration
Configuration
Value
Catalog
manufacturing
Target schema
default
Source Volume schema
manufacturing_schema
Volume
landing
Landing path
/Volumes/manufacturing/manufacturing_schema/landing/


Run the environment setup in a Databricks SQL cell. It creates the following objects:
Catalog: manufacturing
Schema: manufacturing.default (target schema for all pipeline tables)
Schema: manufacturing.manufacturing_schema (holds the source Volume)
Volume: manufacturing.manufacturing_schema.landing
The source path is defined in a Python notebook or pipeline source file as the variable SOURCE_PATH, set to the landing path shown above.
Upload all four CSV files into this Volume.
4.7 Source data profiling code
Run a source data profiling notebook in Databricks (Python) before building the pipeline.
The profiling notebook loops through the four CSV files and, for each file:
Reads the file with the header row and schema inference turned off, so every column is a string.
Prints the total number of rows and columns.
Prints the schema and displays the first five rows.
Counts missing values (null or blank) in every column.

Expected result: Four source files are readable, and their columns, row counts, schemas, and missing values can be inspected.
5. Solution Architecture
The project follows the Medallion Architecture: data moves through three layers, and each layer is cleaner and more useful than the one before. Lakeflow SDP builds the layers, Databricks Workflows runs the pipeline, and the AI/BI Dashboard reads the final Gold tables.

Figure 2: End-to-end solution architecture

Figure 3: The three Medallion layers
Key concepts
If you are new to Databricks, these are the terms used throughout this document.
Concept
What it means in this project
Medallion architecture
A layered design (Bronze, Silver, Gold) that improves data quality step by step.
Delta Lake
The storage format used for all tables in this project.
Auto Loader (cloudFiles)
Reads CSV files from the landing Volume as they arrive.
Lakeflow Spark Declarative Pipelines (SDP)
You declare each dataset in Python; Databricks works out the run order and executes the pipeline.
Streaming table (@dp.table)
A table that processes new incoming data. Used for the Bronze layer.
Materialized view (@dp.materialized_view)
A table defined by a query that the pipeline keeps up to date. Used for the Silver and Gold layers.
Databricks Workflows
Schedules and runs tasks in a defined order.
AI/BI Dashboard
Databricks dashboards built on top of the Gold tables.


6. Bronze Layer: Raw Ingestion
The Bronze layer preserves the original source records before applying any cleaning or transformation.
6.1 Requirements
Read all four CSV files using Auto Loader.
Keep source columns as strings.
Do not trim or standardize source values.
Add ingestion_timestamp.
Add source_file_name.
Store the results as Delta streaming tables.

Figure 4: How a source CSV becomes a Bronze table
6.2 Bronze table mapping
Source file
Target table
machines.csv
bronze_machines
production.csv
bronze_production
quality_inspections.csv
bronze_quality_inspections
machine_downtime.csv
bronze_machine_downtime


6.3 Complete Bronze implementation
The Bronze definitions are written in a Python source file for the Lakeflow SDP pipeline.
The Bronze source file contains:
read_csv(file_name): reads one CSV file with Auto Loader, keeps all columns as strings and selects the file with pathGlobFilter.
add_bronze_metadata(df): adds ingestion_timestamp and source_file_name.
Four streaming tables, one per source file: bronze_machines, bronze_production, bronze_quality_inspections and bronze_machine_downtime.

6.4 Code explanation
Code
Purpose
spark.readStream
Reads incoming files as a stream
cloudFiles
Enables Auto Loader
cloudFiles.format
Specifies CSV format
header
Uses the first row as column names
inferColumnTypes
Keeps source values as strings
pathGlobFilter
Selects the required CSV file
current_timestamp()
Adds ingestion timestamp
_metadata.file_path
Captures source file path
@dp.table
Defines a pipeline streaming table


6.5 Bronze validation
After the pipeline completes, validate the Bronze layer:
Count the rows in bronze_machines, bronze_production, bronze_quality_inspections and bronze_machine_downtime.
Check the ingestion metadata: group bronze_production by source_file_name and ingestion_timestamp and count the records in each group.

6.6 Acceptance criteria
Check
Expected result
Ingestion
All four files are processed
Raw values
Original values are preserved
Metadata
Ingestion timestamp and source file are available
Tables
Four Bronze tables exist
Data types
Source columns are strings


7. Silver Layer: Cleansing and Validation
The Silver layer prepares reliable records for analytics.
For each source, the pipeline creates:
A validated staging table.
A valid records table.
A rejected records table.
The validated staging table contains all records and a validation status. The valid and rejected tables are created from that staging table.
This avoids repeating the same cleaning and validation logic in two independent branches.

Figure 5: The Silver pattern used for every source
7.1 Standardization rules
Field
Standardization
Text fields
Trim spaces
Machine name
Title case
Factory name
Title case
Product name
Title case
Product category
Title case
Shift name
Uppercase
Defect type
Title case
Downtime reason
Title case
Maintenance required
Boolean


7.2 Validation rules
Machines
machine_id must not be empty.
machine_name must not be empty.
factory_id must not be empty.
installation_date must be valid.
ideal_units_per_hour must be non-negative.
machine_id must be unique.
Production
production_id must not be empty.
machine_id must not be empty.
production_date must be valid.
units_produced must be non-negative.
ideal_units must be non-negative.
production time values must be non-negative.
production timestamps must be valid.
production_end must be later than production_start.
production_id must be unique.
Quality Inspections
inspection_id must not be empty.
production_id must not be empty.
inspection_date must be valid.
inspected_units must be greater than zero.
defective_units and good_units must be non-negative.
defective_units must not exceed inspected_units.
inspected_units must equal defective_units plus good_units.
inspection_id must be unique.
Machine Downtime
downtime_id must not be empty.
machine_id must not be empty.
downtime timestamps must be valid.
downtime_end must be later than downtime_start.
downtime_minutes must be non-negative.
maintenance_required must be a recognized Boolean value.
downtime_id must be unique.
7.3 Complete Silver implementation
All Silver definitions belong in the same Lakeflow SDP pipeline source file as the Bronze definitions.
Important source-format assumption: This implementation expects dates in yyyy-MM-dd format and timestamps in yyyy-MM-dd HH:mm:ss format. If your CSV values use a different format, update the parsing patterns before running the pipeline.
The shared code starts with four helper functions that every Silver table reuses:
Function
Purpose
clean_text
Trims leading and trailing spaces from the listed columns.
add_validation
Checks each record against a list of rules. Adds validation_reason (all failed rules) and record_status (VALID or REJECTED).
add_duplicate_rule
Adds duplicate_count: the number of records sharing the same business key.
add_rejection_metadata
Adds rejected_timestamp to rejected records.


7.3.1 Machines Silver
Creates three datasets from bronze_machines: silver_machines_validated (all records with record_status and validation_reason), silver_machines (VALID records only) and silver_machines_rejected (REJECTED records with rejected_timestamp). The standardization rules (7.1) and Machines validation rules (7.2) are applied. installation_date is converted to a date and ideal_units_per_hour to a number; duplicates are detected on machine_id.
Reason code
Raised when
MISSING_MACHINE_ID
machine_id is null or empty
MISSING_MACHINE_NAME
machine_name is null or empty
MISSING_FACTORY_ID
factory_id is null or empty
INVALID_INSTALLATION_DATE
installation_date cannot be parsed as yyyy-MM-dd
INVALID_IDEAL_CAPACITY
ideal_units_per_hour is missing or negative
DUPLICATE_MACHINE_ID
machine_id appears more than once


7.3.2 Production Silver
Creates three datasets from bronze_production: silver_production_validated (all records with record_status and validation_reason), silver_production (VALID records only) and silver_production_rejected (REJECTED records with rejected_timestamp). Dates and timestamps are parsed, minutes are converted to numbers, and unit counts to whole numbers. Duplicates are detected on production_id.
Reason code
Raised when
MISSING_PRODUCTION_ID
production_id is null or empty
MISSING_MACHINE_ID
machine_id is null or empty
INVALID_PRODUCTION_DATE
production_date cannot be parsed as yyyy-MM-dd
INVALID_UNITS_PRODUCED
units_produced is missing or negative
INVALID_IDEAL_UNITS
ideal_units is missing or negative
INVALID_PRODUCTION_MINUTES
planned, run or downtime minutes are missing or negative
INVALID_PRODUCTION_TIMESTAMP
production_start or production_end cannot be parsed as yyyy-MM-dd HH:mm:ss
INVALID_PRODUCTION_DURATION
production_end is not later than production_start
DUPLICATE_PRODUCTION_ID
production_id appears more than once


7.3.3 Quality Inspection Silver
Creates three datasets from bronze_quality_inspections: silver_quality_inspections_validated (all records with record_status and validation_reason), silver_quality_inspections (VALID records only) and silver_quality_inspections_rejected (REJECTED records with rejected_timestamp). The inspection date is parsed and unit counts are converted to whole numbers. Duplicates are detected on inspection_id.
Reason code
Raised when
MISSING_INSPECTION_ID
inspection_id is null or empty
MISSING_PRODUCTION_ID
production_id is null or empty
INVALID_INSPECTION_DATE
inspection_date cannot be parsed as yyyy-MM-dd
INVALID_INSPECTED_UNITS
inspected_units is missing or not greater than zero
INVALID_QUALITY_UNITS
defective_units or good_units is missing or negative
DEFECTIVE_UNITS_EXCEED_INSPECTED
defective_units is greater than inspected_units
QUALITY_UNITS_MISMATCH
inspected_units does not equal defective_units plus good_units
DUPLICATE_INSPECTION_ID
inspection_id appears more than once


7.3.4 Machine Downtime Silver
Creates three datasets from bronze_machine_downtime: silver_machine_downtime_validated (all records with record_status and validation_reason), silver_machine_downtime (VALID records only) and silver_machine_downtime_rejected (REJECTED records with rejected_timestamp). Timestamps are parsed and downtime_minutes is converted to a number. maintenance_required is converted to Boolean: yes, true and 1 become True; no, false and 0 become False; any other value becomes null. Duplicates are detected on downtime_id.
Reason code
Raised when
MISSING_DOWNTIME_ID
downtime_id is null or empty
MISSING_MACHINE_ID
machine_id is null or empty
INVALID_DOWNTIME_TIMESTAMP
downtime_start or downtime_end cannot be parsed as yyyy-MM-dd HH:mm:ss
INVALID_DOWNTIME_DURATION
downtime_end is not later than downtime_start
INVALID_DOWNTIME_MINUTES
downtime_minutes is missing or negative
INVALID_MAINTENANCE_FLAG
maintenance_required is not a recognized Boolean value
DUPLICATE_DOWNTIME_ID
downtime_id appears more than once


7.4 Silver validation
Check valid records: count the rows in silver_machines, silver_production, silver_quality_inspections and silver_machine_downtime.
Check rejected records: review all rows in silver_machines_rejected, silver_production_rejected, silver_quality_inspections_rejected and silver_machine_downtime_rejected.
Analyze rejection reasons: group a rejected table (for example silver_production_rejected) by validation_reason, count the records in each group and sort from highest to lowest.
7.5 Reconciliation
Compare the number of records in bronze_production with the valid records in silver_production and the rejected records in silver_production_rejected.
Expected: Bronze records = Valid records + Rejected records
Repeat for all four source datasets.
7.6 Acceptance criteria
Check
Expected result
Valid records
Meet all validation rules
Rejected records
Include validation reasons
Duplicate keys
All duplicate-key occurrences are rejected
Data types
Correct target types
Reconciliation
Bronze = valid + rejected


8. Gold Layer: Manufacturing Analytics
The Gold layer contains aggregated tables for reporting and dashboard development.
All Gold tables use validated Silver data.
8.1 Metric definitions
Metric
Definition
Total production
Sum of units_produced
Ideal production
Sum of ideal_units
Output vs ideal %
Actual units / ideal units × 100
Total production runs
Count of production records
Total run minutes
Sum of run_minutes
Total downtime
Sum of downtime_minutes
Defect rate %
Defective units / inspected units × 100
Good units
Sum of good_units


8.2 Gold table mapping
Table
Purpose
gold_daily_production
Daily production analysis
gold_machine_performance
Machine performance analysis
gold_quality_analysis
Product quality analysis
gold_downtime_analysis
Machine downtime analysis



Figure 6: Silver tables that feed each Gold table
8.3 Gold implementation code
The Gold definitions are added to the same Lakeflow SDP Python source file.
A. Daily Production
Property
Detail
Source
silver_production joined (left join on machine_id) with silver_machines for factory_id and factory_name
Grouped by
production_date, factory_id, factory_name, product_id, product_name, product_category
Totals
total_units_produced, total_ideal_units, total_run_minutes, total_downtime_minutes, total_planned_minutes (sums); total_production_runs (count of production_id)
Calculated
output_vs_ideal_percentage = total_units_produced / total_ideal_units × 100, rounded to 2 decimals; 0 when total_ideal_units is 0

B. Machine Performance
Property
Detail
Source
silver_production joined (left join on machine_id) with silver_machines
Grouped by
machine_id, machine_name, factory_name, production_line, machine_type
Totals
total_units_produced, total_ideal_units, total_run_minutes, total_downtime_minutes (sums); total_production_runs (count of production_id)
Calculated
machine_performance_percentage = total_units_produced / total_ideal_units × 100, rounded to 2 decimals; 0 when total_ideal_units is 0

C. Quality Analysis
Property
Detail
Source
silver_quality_inspections joined (left join on production_id) with silver_production for product_id, product_name and product_category
Grouped by
product_id, product_name, product_category, defect_type, inspection_result
Totals
total_inspected_units, total_defective_units, total_good_units (sums); total_inspections (count of inspection_id)
Calculated
defect_rate_percentage = total_defective_units / total_inspected_units × 100, rounded to 2 decimals; 0 when total_inspected_units is 0

D. Downtime Analysis
Property
Detail
Source
silver_machine_downtime joined (left join on machine_id) with silver_machines for machine_name, factory_name and production_line
Grouped by
machine_id, machine_name, factory_name, production_line, downtime_reason, maintenance_required
Totals
total_downtime_minutes (sum of downtime_minutes); total_downtime_events (count of downtime_id)

8.4 Gold validation
Preview each Gold table: gold_daily_production, gold_machine_performance, gold_quality_analysis and gold_downtime_analysis.
Check production reconciliation: compare SUM(units_produced) in silver_production with SUM(total_units_produced) in gold_daily_production.
The totals should match, assuming every production record has a valid machine relationship or the left join preserves unmatched production records.
Check quality reconciliation: compare SUM(defective_units) and SUM(good_units) in silver_quality_inspections with SUM(total_defective_units) and SUM(total_good_units) in gold_quality_analysis.
8.5 Acceptance criteria
Check
Expected result
Production
Gold output reconciles with Silver
Machine
Machine-level output is aggregated
Quality
Defective and good units reconcile
Downtime
Downtime minutes reconcile
Tables
Four Gold tables exist
Calculations
Percentage calculations handle zero denominators


9. Lakeflow SDP Pipeline Setup
The pipeline contains all Bronze, Silver and Gold dataset definitions.
9.1 Create the pipeline
Open Databricks.
Navigate to Jobs & Pipelines.
Select Create Pipeline.
Enter the pipeline name: Manufacturing Production & Quality Analytics.
Select Python as the pipeline language.
Select the target catalog: manufacturing.
Select the target schema: default.
Add the Python source file containing all Bronze, Silver and Gold definitions.
Select triggered execution for the initial project run.
Start the pipeline.
9.2 Expected pipeline dependencies

Figure 7: Pipeline dependency graph
Lakeflow SDP automatically resolves dependencies between datasets. You do not need to manually execute Bronze, Silver and Gold in separate notebooks.
10. Orchestration: Databricks Workflows
Databricks Workflows controls when the pipeline runs and what tasks execute after it.
10.1 Workflow design
Task
Responsibility
Task 1
Execute the Lakeflow SDP pipeline
Task 2
Run data validation checks
Task 3
Confirm successful execution



Figure 8: Workflow task sequence
10.2 Create a Workflow
Navigate to Jobs & Pipelines.
Select Create Job.
Name it manufacturing_analytics_workflow.
Add a task.
Select Pipeline as the task type.
Select the Manufacturing Production & Quality Analytics pipeline.
Add a second task for validation if you have created a validation notebook.
Set the validation task to run only when the pipeline task succeeds.
Configure the schedule after testing.
10.3 Optional validation notebook code
Create a separate Python notebook called manufacturing_validation.
The notebook loops through the following tables in manufacturing.default and prints the row count of each:
Bronze: bronze_machines, bronze_production, bronze_quality_inspections, bronze_machine_downtime
Silver (valid): silver_machines, silver_production, silver_quality_inspections, silver_machine_downtime
Gold: gold_daily_production, gold_machine_performance, gold_quality_analysis, gold_downtime_analysis

This notebook is an optional post-pipeline validation task. The rejected tables should also be included when you want a complete reconciliation report.
11. Dashboard: Manufacturing Analytics
The dashboard consumes Gold tables.
Recommended reporting tool
Use Databricks AI/BI Dashboard as the primary deliverable. Power BI can be used as an alternative if required by the organization.

Figure 9: Dashboard layout: three pages
Page 1: Production Overview
KPIs
Total Units Produced
Total Ideal Units
Output vs Ideal %
Total Production Runs
Charts
Daily production trend
Factory-wise production
Product-wise production
Product category production
Dataset: gold_daily_production
Page 2: Machine Performance
KPIs
Total Machines
Total Units Produced
Total Run Minutes
Total Downtime Minutes
Charts
Machine-wise production
Machine performance percentage
Production line performance
Machine-wise downtime
Dataset: gold_machine_performance
Page 3: Quality and Downtime
KPIs
Total Inspected Units
Total Defective Units
Total Good Units
Defect Rate %
Charts
Defects by product
Defect type distribution
Downtime by reason
Machine-wise downtime
Quality dataset
gold_quality_analysis
Downtime dataset
gold_downtime_analysis
Dashboard filters
Production date
Factory
Product category
Machine
Production line
Defect type
Downtime reason
Configure filters only for datasets containing the relevant fields. For example, a production date filter does not automatically apply to the downtime dataset.
12. Final Deliverables
Layer
Table
Contents
Bronze
bronze_machines
Raw machine records
Bronze
bronze_production
Raw production records
Bronze
bronze_quality_inspections
Raw inspection records
Bronze
bronze_machine_downtime
Raw downtime records
Silver
silver_machines
Valid machine records
Silver
silver_machines_rejected
Rejected machine records
Silver
silver_production
Valid production records
Silver
silver_production_rejected
Rejected production records
Silver
silver_quality_inspections
Valid inspection records
Silver
silver_quality_inspections_rejected
Rejected inspection records
Silver
silver_machine_downtime
Valid downtime records
Silver
silver_machine_downtime_rejected
Rejected downtime records
Gold
gold_daily_production
Daily production analytics
Gold
gold_machine_performance
Machine performance
Gold
gold_quality_analysis
Quality analytics
Gold
gold_downtime_analysis
Downtime analytics


Additional deliverables:
One Lakeflow SDP pipeline.
One Databricks Workflow.
One optional validation notebook.
One AI/BI Dashboard with three pages.
13. Business Questions to Answer
#
Business question
Source
1
How many units were produced?
gold_daily_production
2
What is the actual output compared with ideal production?
gold_daily_production
3
Which factory produced the highest output?
gold_daily_production
4
Which product category contributes the most production?
gold_daily_production
5
Which machine produced the highest output?
gold_machine_performance
6
Which machines have the highest downtime?
gold_machine_performance
7
What is the overall defect rate?
gold_quality_analysis
8
Which defect type occurs most frequently?
gold_quality_analysis
9
Which products have the highest defective units?
gold_quality_analysis
10
What are the major reasons for downtime?
gold_downtime_analysis
11
How many records were rejected?
Silver rejected tables
12
How much source data was successfully processed?
Bronze and Silver reconciliation


14. Assumptions and Open Items
Item
Assumption
Impact if different
Machine key
machine_id is unique
Machine reporting may be incorrect
Production key
production_id is unique
Production totals may be overstated
Inspection key
inspection_id is unique
Inspection metrics may be overstated
Downtime key
downtime_id is unique
Downtime metrics may be overstated
Date format
yyyy-MM-dd
Parsing rules must change if different
Timestamp format
yyyy-MM-dd HH:mm:ss
Timestamp parsing must change if different
Relationships
Production and inspections use production_id
Missing relationships affect joined analytics
Load pattern
Files are appended to the landing location
Replacing existing files requires an appropriate ingestion and refresh strategy
Reporting
AI/BI Dashboard is primary
Power BI can be used as an alternative


Final Project Workflow
Four CSV files → Bronze → Silver (Valid + Rejected) → Gold → Lakeflow SDP → Databricks Workflows → AI/BI Dashboard
The project is designed as an intermediate-level, file-based manufacturing analytics pipeline. It demonstrates ingestion, transformation, data quality, aggregation, orchestration, and reporting without introducing unnecessary enterprise-level complexity.
