# Week 3 – PySpark + Data Modeling + Airflow Orchestration

## Overview
ETL pipeline that fetches clinical trial data from ClinicalTrials.gov,
models it into a star schema using PySpark, and orchestrates the workflow with Airflow.

---

## Star Schema

### Fact Table: `clinical_trials_fact`
| Column | Type | Description |
|---|---|---|
| trial_id | string | FK to dim_trial |
| sponsor_id | string | FK to dim_sponsor |
| start_date | date | Trial start date |
| completion_date | date | Trial completion date |
| phase | string | Trial phase |
| status | string | Overall status |
| location_country | string | Partition key |

### Dimension Table: `dim_trial`
| Column | Type | Description |
|---|---|---|
| trial_id | string | NCT ID |
| title | string | Official title |
| study_type | string | Observational / Interventional |
| intervention_type | string | Drug, Device, etc. |

### Dimension Table: `dim_sponsor`
| Column | Type | Description |
|---|---|---|
| sponsor_id | string | UUID (hashed from name) |
| name | string | Sponsor name |

---

## Project Structure
```
├── dags/
│   ├── clinical_trials_dag.py   # Airflow DAG
│   └── pyspark_modeling.py      # PySpark modeling script
├── data/                        # Raw JSON from API
├── output/                      # Partitioned Parquet output
│   ├── fact_clinical_trials/    # Partitioned by location_country
│   ├── dim_trial/
│   └── dim_sponsor/
├── Dockerfile                   # Airflow + Java image
├── docker-compose.yaml
└── .env
```

---

## DAG: `clinical_trials_etl_dag`
```
extract_task → transform_task → load_task
```

| Task | Description |
|---|---|
| extract_task | Fetches 100 cancer trials from ClinicalTrials.gov API v2 |
| transform_task | PySpark job — flattens JSON, builds star schema, writes Parquet |
| load_task | Logs output file paths (local storage) |

---

## Setup

### Prerequisites
- Docker Desktop
- Docker Compose

### Run
```bash
docker compose build
docker compose up -d
```

Visit **http://localhost:8080** — login with `airflow / airflow`

---

## Output
- Fact table partitioned by `location_country`
- Dimension tables as flat Parquet files
- Analytics-ready star schema