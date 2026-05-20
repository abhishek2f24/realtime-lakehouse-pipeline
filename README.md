# Real-Time Lakehouse Pipeline

Production-grade streaming data platform built with Apache Kafka, PySpark Structured Streaming, Delta Lake, Snowflake, dbt, and Apache Airflow — orchestrated end-to-end on Azure/AWS with full CI/CD.

![Architecture](https://img.shields.io/badge/Architecture-Medallion%20Lakehouse-blue?style=flat-square)
![Kafka](https://img.shields.io/badge/Kafka-2.8-231F20?style=flat-square&logo=apachekafka)
![Spark](https://img.shields.io/badge/PySpark-3.5-E25A1C?style=flat-square&logo=apachespark)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.0-00ADD8?style=flat-square)
![Snowflake](https://img.shields.io/badge/Snowflake-Latest-29B5E8?style=flat-square&logo=snowflake)
![dbt](https://img.shields.io/badge/dbt-1.8-FF694B?style=flat-square&logo=dbt)
![Airflow](https://img.shields.io/badge/Airflow-2.9-017CEE?style=flat-square&logo=apacheairflow)
![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?style=flat-square&logo=githubactions)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                      │
│  E-commerce Events · IoT Sensors · User Activity · Transaction Feeds    │
└──────────────────────────────┬──────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                     INGESTION LAYER                                      │
│                                                                          │
│   ┌─────────────────────────────────────────────────┐                   │
│   │           Apache Kafka (3-broker cluster)        │                   │
│   │                                                  │                   │
│   │  orders-topic  │  payments-topic  │  events-topic│                   │
│   └─────────────────────────────────────────────────┘                   │
│                                                                          │
│   Throughput: ~1M events/hour  │  Partitions: 12  │  Replication: 3    │
└──────────────────────────────┬──────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                   STREAMING PROCESSING                                   │
│                                                                          │
│   ┌──────────────────────────────────────────────┐                      │
│   │     PySpark Structured Streaming              │                      │
│   │     on Databricks / Azure HDInsight           │                      │
│   │                                              │                      │
│   │  ● Schema validation & bad-record quarantine │                      │
│   │  ● Watermarking for late-arriving events     │                      │
│   │  ● Stateful aggregations (5-min windows)     │                      │
│   │  ● Exactly-once delivery via Delta Lake      │                      │
│   └──────────────────────────────────────────────┘                      │
└──────────────────────────────┬──────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│              STORAGE — MEDALLION ARCHITECTURE                            │
│                                                                          │
│   BRONZE (Raw)          SILVER (Cleansed)       GOLD (Serving)          │
│   ┌──────────────┐      ┌──────────────┐        ┌──────────────┐        │
│   │ Delta Lake   │ ───► │ Delta Lake   │ ─────► │  Snowflake   │        │
│   │ Azure ADLS   │      │ Validated +  │        │  Data Mart   │        │
│   │ Raw events   │      │ Deduplicated │        │  dbt models  │        │
│   └──────────────┘      └──────────────┘        └──────────────┘        │
│                                                                          │
│   Format: Parquet + Delta   │   Governance: Unity Catalog + RBAC        │
└──────────────────────────────┬──────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│              TRANSFORMATION — dbt on Snowflake                           │
│                                                                          │
│   stg_orders → int_orders_enriched → fct_transactions                   │
│   stg_users  → dim_users                                                 │
│   stg_events → fct_user_activity                                         │
│                                                                          │
│   ● 50+ dbt tests (not-null, unique, referential integrity)             │
│   ● Great Expectations data quality on Silver layer                     │
│   ● dbt docs + lineage auto-published on every deploy                   │
└──────────────────────────────┬──────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│              ORCHESTRATION — Apache Airflow (Astronomer)                 │
│                                                                          │
│   DAG: lakehouse_pipeline                                                │
│   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐           │
│   │ Kafka    │──►│ Spark    │──►│ dbt run  │──►│ Quality  │           │
│   │ health   │   │ stream   │   │ + test   │   │ alerts   │           │
│   └──────────┘   └──────────┘   └──────────┘   └──────────┘           │
│                                                                          │
│   Schedule: Continuous streaming + hourly dbt batch                     │
└──────────────────────────────┬──────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────────┐
│              SERVING & MONITORING                                         │
│                                                                          │
│   Power BI  │  Grafana dashboards  │  Prometheus metrics  │  PagerDuty  │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Key Design Decisions

| Decision | Choice | Why |
|---|---|---|
| Stream processor | PySpark Structured Streaming | Exactly-once semantics, native Delta Lake integration |
| Storage format | Delta Lake | ACID transactions, time-travel, schema evolution |
| Transformation | dbt on Snowflake | Version-controlled SQL, lineage, testing built-in |
| Orchestration | Airflow | Mature, observable, retry logic, SLA monitoring |
| Partitioning | `event_date` / `event_hour` | Optimizes downstream query performance |
| Late data handling | 10-min watermark | Balances completeness vs latency |
| Schema enforcement | Quarantine pattern | Bad records isolated, never lost |

---

## Project Structure

```
realtime-lakehouse-pipeline/
├── ingestion/
│   ├── kafka_producer.py          # Simulates e-commerce event streams
│   ├── kafka_consumer_monitor.py  # Lag monitoring
│   └── requirements.txt
├── streaming/
│   ├── spark_streaming_job.py     # PySpark Structured Streaming job
│   ├── schema.py                  # Event schemas (Avro-compatible)
│   └── requirements.txt
├── dbt/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── bronze/                # Raw staging models
│   │   ├── silver/                # Cleansed + enriched
│   │   └── gold/                  # Business-ready aggregates
│   └── tests/                     # Custom dbt tests
├── orchestration/
│   └── dags/
│       └── lakehouse_pipeline.py  # Airflow DAG
├── terraform/
│   ├── main.tf                    # Azure infrastructure
│   ├── variables.tf
│   └── outputs.tf
├── monitoring/
│   └── grafana_dashboard.json
├── .github/
│   └── workflows/
│       └── ci.yml                 # Lint → Test → dbt compile → Deploy
└── docker-compose.yml             # Local dev: Kafka + Spark + Airflow
```

---

## Quick Start (Local)

**Prerequisites:** Docker, Docker Compose, Python 3.11+

```bash
git clone https://github.com/Abhishek2f24/realtime-lakehouse-pipeline.git
cd realtime-lakehouse-pipeline

# Start Kafka + Spark + Airflow locally
docker-compose up -d

# Install Python dependencies
pip install -r ingestion/requirements.txt

# Start producing events
python ingestion/kafka_producer.py --topic orders --rate 1000

# In another terminal — start the Spark streaming job
spark-submit \
  --packages io.delta:delta-spark_2.12:3.0.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  streaming/spark_streaming_job.py

# Run dbt transformations (requires Snowflake credentials)
cd dbt && dbt run && dbt test
```

---

## Performance Benchmarks

| Metric | Value |
|---|---|
| Kafka ingestion rate | ~1M events/hour |
| Spark streaming lag | < 30 seconds end-to-end |
| Delta Lake write throughput | ~500 MB/min |
| dbt model run time (full refresh) | < 8 minutes |
| Data freshness (Bronze) | < 1 minute |
| Data freshness (Gold/Snowflake) | < 15 minutes |

---

## Cloud Deployment (Azure)

```bash
# Provision infrastructure
cd terraform
terraform init
terraform plan -var-file=prod.tfvars
terraform apply

# Infrastructure created:
# - Azure Event Hub (Kafka-compatible)
# - Azure Databricks workspace
# - Azure Data Lake Storage Gen2
# - Snowflake warehouse (via Snowflake Terraform provider)
# - Azure Airflow (Astronomer on AKS)
```

---

## Author

**Abhishek Kumar Maurya** — Senior Data Engineer  
[LinkedIn](https://linkedin.com/in/abhishek2f24) · [GitHub](https://github.com/Abhishek2f24) · abhishek2f24@gmail.com  
Open to remote Senior Data Engineer roles — US · UK · Australia · Europe
