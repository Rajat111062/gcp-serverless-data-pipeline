# GCP Serverless Data Pipeline



A portfolio project by **Rajat Sahu**, Data Engineer (GCP & AWS | Python, SQL, dbt, Airflow), showing how I design and deliver serverless cloud data pipelines end to end — from a client requirement to a production-ready, documented delivery.

> All code, schemas and examples in this repository are generic and illustrative. No company or client confidential data, credentials or proprietary logic is included.

## 🔄 My delivery process

**Client Requirement → POC Document & Suggestions → Architecture Document → Serverless Cloud Data Pipeline (GCP/AWS, Python, SQL, dbt, Airflow) → Client Delivery**

1. **Client Requirement** — Understand the business problem, source systems, data volumes, freshness/SLA needs, security and reporting outcomes.
2. **POC Document & Suggestions** — Validate feasibility with a small proof of concept; document options, trade-offs, cost estimates and recommendations.
3. **Architecture Document** — Finalise ingestion, storage, transformation, orchestration, data quality, security and monitoring design for client sign-off.
4. **Serverless Cloud Data Pipeline** — Build with GCP/AWS serverless services, Python, SQL, dbt models and Airflow orchestration, with tests and CI/CD.
5. **Client Delivery** — UAT support, documentation, handover, monitoring/alerts and hypercare.

## 🏗️ Sample architecture

```mermaid
flowchart LR
    A[Client Requirement] --> B[POC Document<br/>& Suggestions]
    B --> C[Architecture<br/>Document]
    C --> D[Serverless Cloud<br/>Data Pipeline]
    D --> E[Client Delivery]

    subgraph Pipeline [GCP / AWS Serverless Pipeline]
        S[Sources: APIs, Files,<br/>Databases, Events] --> I[Ingestion<br/>Cloud Functions / Lambda<br/>Pub/Sub / EventBridge]
        I --> L[Raw / Landing Zone<br/>Cloud Storage / S3]
        L --> T[Transformation<br/>Python + SQL + dbt<br/>BigQuery / Redshift]
        T --> M[Curated Marts<br/>Star Schema]
        M --> R[Reporting & BI<br/>Dashboards / APIs]
        O[Airflow Orchestration<br/>Scheduling, Retries, Alerts] -.-> I
        O -.-> T
        Q[Data Quality Tests<br/>dbt tests, Reconciliation] -.-> T
    end

    D --> Pipeline
```

### Design principles

- **Serverless first:** pay-per-use compute (Cloud Functions/Lambda, BigQuery), no idle clusters to manage.
- **ELT with dbt:** raw data landed unchanged; version-controlled SQL models build staging → intermediate → marts layers.
- **Idempotent & incremental:** partition by date, merge/upsert on business keys, safe re-runs and backfills.
- **Data quality built in:** dbt tests (unique, not-null, relationships, freshness), row-count reconciliation and alerting.
- **Secure by design:** least-privilege IAM, secrets in Secret Manager, encryption at rest/in transit, PII masking where required.
- **Observable:** structured logging, pipeline run metadata, failure alerts and SLA dashboards.
![GCP](https://img.shields.io/badge/GCP-4285F4?style=for-the-badge&logo=googlecloud&logoColor=white) ![AWS](https://img.shields.io/badge/AWS-232F3E?style=for-the-badge&logo=amazonaws&logoColor=white) ![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white) ![SQL](https://img.shields.io/badge/SQL-4479A1?style=for-the-badge&logo=mysql&logoColor=white) ![dbt](https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&logo=dbt&logoColor=white) ![Airflow](https://img.shields.io/badge/Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)

![Serverless data pipeline architecture](media-generation-rajat-linkedin-banner-visual-0-a4e12bcb-3759-40d7-850c-075ff884cf10.jpg)

## 🛠️ Tech stack

| Layer | GCP | AWS | Tools |
|---|---|---|---|
| Ingestion | Cloud Functions, Pub/Sub, Dataflow | Lambda, EventBridge, Kinesis | Python, REST APIs |
| Storage | Cloud Storage, BigQuery | S3, Redshift | Parquet, partitioned tables |
| Transformation | BigQuery SQL | Redshift SQL | dbt, SQL, Python |
| Orchestration | Cloud Composer | MWAA | Apache Airflow |
| Quality & CI/CD | Cloud Build | CodePipeline | dbt tests, GitHub Actions |

## 📂 Example code (generic)

### 1. Airflow DAG — daily serverless ELT

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

def extract_to_landing(**context):
    """Extract source data to the landing zone (generic example)."""
    ds = context["ds"]
    print(f"Extracting partition {ds} to gs://landing-bucket/raw/dt={ds}/")
    # e.g. call a REST API / read a database and write Parquet files

with DAG(
    dag_id="serverless_elt_daily",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["gcp", "dbt", "serverless"],
) as dag:
    extract = PythonOperator(task_id="extract_to_landing", python_callable=extract_to_landing)
    transform = BashOperator(task_id="dbt_run", bash_command="dbt run --select staging marts")
    test = BashOperator(task_id="dbt_test", bash_command="dbt test")

    extract >> transform >> test
```

### 2. dbt model — incremental fact table

```sql
-- models/marts/fct_daily_activity.sql
{{ config(materialized='incremental', unique_key='activity_id',
           partition_by={'field': 'activity_date', 'data_type': 'date'}) }}

select
    activity_id,
    user_id,
    date(activity_ts) as activity_date,
    activity_type,
    amount
from {{ ref('stg_activity') }}
{% if is_incremental() %}
where activity_date > (select max(activity_date) from {{ this }})
{% endif %}
```

### 3. SQL — daily KPI aggregation

```sql
select
    activity_date,
    count(distinct user_id) as active_users,
    count(*) as total_events,
    sum(amount) as total_amount
from analytics.fct_daily_activity
where activity_date >= date_sub(current_date(), interval 30 day)
group by activity_date
order by activity_date;
```

## 💼 Project experience behind this approach

- **TELUS International** — Data Warehouse Developer (Jun 2024 – present): 25+ pipelines supporting Marketing, Sales, Finance and Security teams.
- **Pisoftek** — AWS-based data solutions for a Canada-based client, achieving 40%+ performance improvement.
- **Witzeal Technologies** — Data analytics across 4 products; 150+ reports delivered.
- **U2opia** — Product data and analytics.

## 👤 About the author

**Rajat Sahu** — Data Engineer with 6+ years of experience, based in Noida, India.

- GitHub: https://github.com/Rajat111062
- LinkedIn: https://www.linkedin.com/in/rajat-sahu-484329b1
