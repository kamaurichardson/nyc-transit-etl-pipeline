
# NYC Transit ETL Pipeline

## Overview
An end-to-end data engineering project using
Python, SQL, Apache Spark, and Databricks.

## Project Goals
- Extract public NYC transit data
- Clean and validate datasets
- Transform data using Python and PySpark
- Load processed data into structured storage
- Analyze transit trends using SQL
- Develop a repeatable ETL workflow

## Technologies
- Python
- Pandas
- SQL
- Apache Spark / PySpark
- Databricks

## Project Status

Day 9 of 14 completed.

### Implemented
- REST API data extraction
- Pandas ETL pipeline
- SQLite storage and SQL queries
- PySpark data transformations
- Parquet storage
- Data quality validation
- Fact and dimension modeling
- Spark joins and analytical window functions
- Databricks cloud integration
- Unity Catalog
- Delta Lake tables
- Local-to-cloud data reconciliation

### Upcoming
- Full Medallion Architecture
- Advanced SQL
- Incremental data ingestion
- Logging and automated testing
- Final project documentation

## Getting Started
1. Clone the repository.
2. Create a Python virtual environment.
3. Install project dependencies.
4. Run the pipeline using:
   python src/pipeline.py

## PySpark Integration

The project includes an Apache Spark implementation
for scalable data transformation and analysis.

Current Spark functionality:
- Local Spark session initialization
- JSON data ingestion
- DataFrame inspection and schema inference
- Column selection and type conversion
- Data filtering and sorting
- Ridership aggregation by borough

### Environment
- Python 3.14
- Java 17
- PySpark 4.1.4

### Run Spark Transformation

python src/spark_transform.py

## PySpark Transformation Pipeline

The Spark implementation supports:

- Reusable data transformation functions
- Schema and data type conversion
- Safe timestamp parsing
- Duplicate record removal
- Missing value handling
- Numeric data validation
- Date and hour extraction
- Parquet storage with Snappy compression
- Spark SQL queries and aggregations

### Run the Spark Workflow

Transform and save the raw transit data:

`python src/spark_transform.py`

Query the processed Parquet dataset:

`python src/spark_query.py`

### Validation Results

- Input records: 1,000
- Output records: 1,000
- Output columns: 13
- Consistent ridership totals before and after storage

## Data Quality and Validation

The project includes a PySpark data validation
workflow tested against a synthetic dirty dataset.

Features:
- Explicit schema definition
- Missing value profiling
- String normalization
- Safe numeric and timestamp conversion
- Conditional validation rules
- Duplicate detection and removal
- Rejected record quarantine
- Data quality reporting
- Automated assertion-based validation
- Record count reconciliation

### Run Data Validation

`python src/spark_validation.py`

### Test Results

- Input records: 10
- Rejected records: 7
- Duplicates removed: 1
- Cleaned records: 2
- Clean record rate: 20%
- All validation assertions passed

## Relational Data Modeling and Analytics

The PySpark workflow separates transit data into
fact and dimension tables and produces analytical
datasets through joins and window functions.

### Features

- Fact and dimension table creation
- Station key uniqueness validation
- Inner, left, and left anti joins
- Join cardinality validation
- Ridership total reconciliation
- Multi-column aggregations
- Station rankings by borough
- Cumulative hourly ridership
- Hour-over-hour ridership changes
- Percentage change calculations
- Analytical Parquet datasets

### Run the Analytical Workflow

`python src/spark_joins.py`

`python src/spark_analytics.py`

## Databricks Cloud Integration

The project includes a cloud-based data engineering
workflow implemented using Databricks Free Edition.

### Features

- Serverless Spark compute
- Unity Catalog schemas and volumes
- Local-to-cloud data feed transfer
- Cloud-based PySpark transformations
- Schema enforcement and data cleaning
- Managed Delta Lake tables
- Databricks SQL queries
- Analytical aggregations and visualizations
- Local-to-cloud data reconciliation
- Introductory Medallion Architecture

### Databricks Notebook

[View the Databricks ETL Notebook](notebooks/nyc_transit_databricks.ipynb)

### Validation Results

- Input records: 1,000
- Cleaned records: 1,000
- Output columns: 13
- Total sample ridership: 50,908
- Consistent local and cloud ridership totals
- All reconciliation assertions passed