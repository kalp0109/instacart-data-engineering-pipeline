# Instacart End-to-End Data Engineering Pipeline

An end-to-end Data Engineering project implementing batch and real-time data processing using AWS S3, Apache Kafka, Databricks, Delta Lake, and Power BI.

## Project Overview

This project demonstrates the design and implementation of a scalable data engineering pipeline using the Instacart Market Basket Analysis dataset.

The pipeline processes historical transactional data through batch ingestion and transformations, while simulated order events are generated and processed through a real-time streaming pipeline.

The processed data is organized into analytical Gold tables and visualized through Power BI dashboards.

## Architecture

The project consists of two integrated data processing workflows:

**1. Batch Processing**
- Instacart CSV datasets
- AWS S3 for raw data storage
- Databricks for Bronze, Silver and Gold transformations
- Delta Lake tables for analytical storage
- Power BI for business reporting

**2. Streaming Processing**
- Python Faker for generating simulated order events
- Apache Kafka for event streaming
- Python Kafka consumer for event consumption
- AWS S3 for streaming event storage
- Databricks Auto Loader for incremental file ingestion
- Delta Lake for streaming data processing
- CDC and SCD Type 2 for order history tracking
- Power BI for streaming analytics

Refer to the `architecture/` folder for architecture and data model diagrams.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Event generation and Kafka consumer |
| Apache Kafka | Real-time event streaming |
| Faker | Synthetic order event generation |
| AWS S3 | Cloud object storage |
| AWS CLI | S3 interaction |
| Databricks | Data processing and transformations |
| Apache Spark / PySpark | Distributed data processing |
| Delta Lake | Reliable data storage |
| Unity Catalog | Data governance and organization |
| Auto Loader | Incremental file ingestion |
| SQL | Data transformations and analytics |
| Power BI | Interactive dashboards |
| Git & GitHub | Version control |


## Dataset

This project uses the Instacart Market Basket Analysis dataset.

**Source:** [Kaggle – Instacart Market Basket Analysis](https://www.kaggle.com/competitions/instacart-market-basket-analysis/data)

The dataset contains six CSV files:

- orders.csv
- order_products__prior.csv
- order_products__train.csv
- products.csv
- aisles.csv
- departments.csv
The raw dataset files are not stored in this repository. Users can download them directly from Kaggle.
### Data Ingestion

1. Download the dataset from Kaggle.
2. Upload the CSV files to the project's AWS S3 raw zone.
3. Ingest the data into Databricks using Apache Spark.
4. Transform the data through Bronze, Silver and Gold layers.
   
## Batch Data Engineering Pipeline

The batch pipeline processes historical Instacart datasets using the Medallion architecture.

### Bronze Layer
- Ingested raw CSV datasets into Databricks.
- Created Bronze Delta tables.
- Performed initial data validation.
- Checked primary-key uniqueness and foreign-key relationships.

### Silver Layer
- Cleaned and transformed raw data.
- Corrected data types.
- Applied joins and data transformations.
- Performed data quality checks.
- Organized columns for downstream analytical processing.

### Gold Layer
Created analytical tables for reporting:

- `dim_products`
- `dim_users`
- `fact_orders`
- `fact_order_products`

These tables form the basis of the Power BI batch analytics dashboard.

### Event Generation
- Generated synthetic order events using Python Faker.
- Simulated INSERT, UPDATE and DELETE operations.
- Included event IDs, event versions and event timestamps.

### Kafka Producer and Consumer
- Published events to the Kafka topic `orders_topic`.
- Consumed events using a Python Kafka consumer.
- Uploaded consumed event files to AWS S3.

### Databricks Streaming Ingestion
- Used Databricks Auto Loader to ingest JSON event files from S3.
- Created streaming Bronze and Silver tables.
- Used checkpoints and schema tracking for incremental ingestion.

### CDC and SCD Type 2
Implemented incremental change processing to maintain order history.

Key capabilities:
- INSERT, UPDATE and DELETE event processing.
- Event version tracking.
- Handling duplicate and out-of-order events.
- Maintaining historical versions of orders.
- Tracking current and historical records.
- Maintaining deletion indicators.

The Gold streaming table is:

`instacart.gold.order_history`

Important SCD Type 2 columns include:
- `valid_from`
- `valid_to`
- `is_current`
- `is_deleted`
- `event_version`

### Batch Analytics Dashboard
Focuses on historical order and product analytics using Gold dimensional and fact tables.

### Streaming CDC Analytics Dashboard
Focuses on:
- Total events
- INSERT, UPDATE and DELETE event counts
- Current orders
- Deleted orders
- Current versus historical versions
- CDC events by operation
- Order history details

Dashboard screenshots will be added to the `powerbi/` folder.

## Repository Structure

```text
instacart-data-engineering-pipeline/
│
├── architecture/
│   ├── Gold_layer.drawio
│   ├── Instacart_architecture.drawio
│   └── Relationship.drawio
│
├── instacart_databrick/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformations.py
│   ├── 03_Streaming_data.py
│   └── 04_Gold_Layer.py
│
├── streaming/
│   ├── config/
│   │   └── kafka_config.py
│   ├── consumer/
│   │   └── kafka_consumer.py
│   └── producer/
│       ├── generate_events.py
│       └── requirements.txt
│
├── powerbi/                 # Dashboard screenshots
├── docs/                    # Additional documentation
│
├── .gitignore
└── README.md
```

## Setup and Execution

### Prerequisites
- Python 3
- Apache Kafka
- AWS account and configured AWS CLI
- AWS S3 bucket
- Databricks workspace with Unity Catalog
- Power BI Desktop

### 1. Clone the Repository

```bash
git clone https://github.com/kalp0109/instacart-data-engineering-pipeline.git

cd instacart-data-engineering-pipeline
```

### 2. Set Up Python Environment

```bash
python -m venv .venv

source .venv/bin/activate
```

Install dependencies:

```bash
pip install -r streaming/producer/requirements.txt
```

### 3. Configure Kafka and AWS

- Start the Kafka broker.
- Configure the Kafka topic `orders_topic`.
- Configure AWS CLI credentials securely.
- Update the project configuration with your Kafka and S3 settings where required.

Never commit AWS credentials, access keys, tokens or other secrets to GitHub.

### 4. Run the Streaming Producer

```bash
python -m streaming.producer.generate_events
```

### 5. Run the Kafka Consumer

```bash
python -m streaming.consumer.kafka_consumer
```

### 6. Run Databricks Notebooks

Import the exported Python notebooks from `instacart_databrick/` into your Databricks workspace.

Execute the batch and streaming workflows using the appropriate configurations and source paths.

## Key Data Engineering Concepts Demonstrated

- Batch data ingestion
- Real-time event streaming
- AWS S3 cloud storage
- Medallion architecture
- Bronze, Silver and Gold layers
- Apache Spark and PySpark transformations
- Delta Lake
- Databricks Unity Catalog
- Auto Loader
- Incremental ingestion
- Change Data Capture (CDC)
- Slowly Changing Dimension Type 2 (SCD Type 2)
- Event version management
- Duplicate and out-of-order event handling
- Data quality validation
- Dimensional data modeling
- Power BI analytics

## Project Outcome

Built an end-to-end data engineering solution demonstrating batch and streaming data processing, cloud storage integration, incremental CDC processing, historical data tracking and analytical reporting.

The project brings together data engineering technologies and concepts commonly used in modern cloud-based data platforms.

## Power BI Dashboards

Two separate dashboards were developed to analyze batch and streaming data.

### Batch Analytics Dashboard

The batch analytics dashboard provides insights into customer activity, orders, product performance, and purchasing patterns.

![Batch Dashboard Overview](powerbi/batch_dashboard_overview.png)

![Batch Dashboard Details](powerbi/batch_dashboard_details.png)

### Streaming CDC Analytics Dashboard

The streaming dashboard analyzes:
- Total events
- INSERT, UPDATE and DELETE event counts
- Current and deleted orders
- Current versus historical versions
- CDC events by operation
- Order history details

## Author

**Kalpana Pandit**

Data Engineering | Python | SQL | PySpark | Apache Kafka | AWS | Databricks | Delta Lake | Power BI

[GitHub Repository](https://github.com/kalp0109/instacart-data-engineering-pipeline)
