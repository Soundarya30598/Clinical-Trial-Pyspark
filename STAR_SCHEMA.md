# Star Schema – Clinical Trials Data Model

## Overview
This document describes the star schema designed for the Clinical Trials analytics pipeline.
Raw data is sourced from the ClinicalTrials.gov API v2, transformed using PySpark,
and stored as partitioned Parquet files.

---

## Schema Diagram
```
                    +------------------+
                    |   dim_trial      |
                    |------------------|
                    | trial_id (PK)    |
                    | title            |
                    | study_type       |
                    | intervention_type|
                    +--------+---------+
                             |
                             | FK: trial_id
                             |
+----------------+   +-------+------------------+   +------------------+
|  dim_sponsor   |   | clinical_trials_fact     |   |   dim_date       |
|----------------|   |--------------------------|   |------------------|
| sponsor_id (PK)|---| trial_id (FK)            |   | date_id (PK)     |
| name           |   | sponsor_id (FK)          |   | day              |
+----------------+   | start_date               |---| month            |
                     | completion_date          |   | year             |
                     | phase                    |   +------------------+
                     | status                   |
                     | location_country (PARTITION)
                     +--------------------------+
```

---

## Tables

### Fact Table: `clinical_trials_fact`
| Column | Type | Description | Notes |
|---|---|---|---|
| trial_id | string | FK to dim_trial | NCT ID |
| sponsor_id | string | FK to dim_sponsor | UUID surrogate key |
| start_date | date | Trial start date | |
| completion_date | date | Trial completion date | |
| phase | string | Trial phase | PHASE1, PHASE2, etc. |
| status | string | Overall status | COMPLETED, TERMINATED, etc. |
| location_country | string | Country of trial | **Partition key** |

### Dimension Table: `dim_trial`
| Column | Type | Description |
|---|---|---|
| trial_id | string | NCT ID (Primary Key) |
| title | string | Official trial title |
| study_type | string | INTERVENTIONAL / OBSERVATIONAL |
| intervention_type | string | DRUG, RADIATION, DEVICE, etc. |

### Dimension Table: `dim_sponsor`
| Column | Type | Description |
|---|---|---|
| sponsor_id | string | UUID hashed from sponsor name |
| name | string | Lead sponsor name |

### Dimension Table: `dim_date` *(optional)*
| Column | Type | Description |
|---|---|---|
| date_id | string | YYYYMMDD format |
| day | int | Day of month |
| month | int | Month number |
| year | int | Year |

---

## Partitioning Strategy
The fact table is partitioned by `location_country` because:
- Most analytics queries filter by country
- Enables partition pruning — only relevant country folders are scanned
- Reduces query time significantly on large datasets

**Output structure:**
```
output/
├── fact_clinical_trials/
│   ├── location_country=United States/
│   │   └── part-0000.parquet
│   ├── location_country=France/
│   │   └── part-0000.parquet
│   └── ...
├── dim_trial/
│   └── part-0000.parquet
└── dim_sponsor/
    └── part-0000.parquet
```

---

## Design Decisions
- **Surrogate keys**: `sponsor_id` is generated using UUID5 hashed from the sponsor name ensuring consistency across runs
- **Fact table is lean**: Only metrics and foreign keys — no descriptive attributes
- **Dimensions are denormalized**: Single flat table per dimension for analytics simplicity
- **Parquet format**: Columnar storage for fast analytical reads, supports predicate pushdown
- **LocalExecutor**: Sufficient for local development, can scale to CeleryExecutor in production

---

## Sample Join Query
```python
result = fact \
    .join(dim_trial, on="trial_id", how="left") \
    .join(dim_sponsor, on="sponsor_id", how="left") \
    .select("trial_id", "title", "phase", "status",
            "location_country", "name")
```

---

## Tools Used
| Tool | Purpose |
|---|---|
| PySpark 3.5.1 | Data transformation and modeling |
| Apache Airflow 2.9.2 | Pipeline orchestration |
| PostgreSQL 15 | Airflow metadata store |
| Docker | Container orchestration |
| Parquet | Columnar storage format |

F:\Pyspark\
├── Dockerfile
├── docker-compose.yaml
├── .env
├── STAR_SCHEMA.md        ← new
├── README.md
├── analytics_queries.py  ← new
├── dags\
│   ├── clinical_trials_dag.py
│   └── pyspark_modeling.py
├── data\
└── output\