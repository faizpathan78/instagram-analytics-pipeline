\# Instagram Analytics ETL Pipeline



End-to-end ETL pipeline processing 30,000 real Instagram posts into AWS RDS MySQL with 5 business insights — runs in under 9 seconds.



\## Stack

Python 3.12 · pandas · MySQL 8.4 · AWS RDS · python-dotenv



\## Pipeline

CSV (29,999 rows) → extract.py → transform.py → load.py → analyze.py

Single command: `python src/main.py`

## What it does
- **Extract** — reads and validates 29,999 rows, checks for nulls
- **Transform** — fixes data types, engineers `engagement_score` column, builds star schema (3 tables)
- **Load** — bulk inserts into AWS RDS MySQL, idempotent with `INSERT IGNORE`
- **Analyze** — runs 5 SQL queries, exports results to CSV

## Database Schema
| Table | Rows | Description |
|---|---|---|
| dim_accounts | 20 | One row per unique account |
| fact_posts | 29,999 | Every post with engagement metrics |
| agg_daily_performance | 366 | Pre-aggregated daily summaries |

## Key Findings
- Fashion content has the highest viral rate — **26.5%**
- Best time to post — **3am** (avg engagement score: 616.9)
- Account with 3K followers generated **9.4M total reach**

## Setup
```bash
git clone https://github.com/faizpathan78/instagram-analytics-pipeline.git
cd instagram-analytics-pipeline/social_pipeline
python -m venv venv && venv\Scripts\activate
pip install pandas mysql-connector-python python-dotenv sqlalchemy
cp .env.example .env   # add your DB credentials
python src/main.py
```

## Performance
| Phase | Time |
|---|---|
| Extract | 0.42s |
| Transform | 0.65s |
| Load | 6.42s |
| Analytics | 0.80s |
| **Total** | **8.29s** |

