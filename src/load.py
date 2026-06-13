import mysql.connector
import pandas as pd
import logging
import os
from dotenv import load_dotenv

# Load credentials from .env file
# This is why we never hardcode passwords
load_dotenv()

logger = logging.getLogger(__name__)


def get_connection():
    """
    Creates and returns a MySQL connection.
    Reads credentials from environment variables — never from code.
    Industry standard: credentials live in .env, not in Git.
    """
    return mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT")),
        database=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD")
    )


def create_tables(cursor):
    """
    Creates all 3 tables if they don't already exist.
    IF NOT EXISTS = safe to re-run the pipeline anytime.
    This is called idempotency — a core DE principle.
    """
    logger.info("Creating tables if not exist...")

    # dim_accounts — one row per unique account
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS dim_accounts (
            account_id      INT PRIMARY KEY,
            account_type    VARCHAR(20),
            follower_count  INT,
            avg_engagement  FLOAT,
            total_posts     INT,
            created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # fact_posts — one row per post, FK to dim_accounts
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS fact_posts (
            post_id                  VARCHAR(20) PRIMARY KEY,
            account_id               INT,
            media_type               VARCHAR(20),
            content_category         VARCHAR(50),
            traffic_source           VARCHAR(50),
            has_call_to_action       BOOLEAN,
            post_datetime            DATETIME,
            post_date                DATE,
            post_hour                INT,
            day_of_week              VARCHAR(15),
            likes                    INT,
            comments                 INT,
            shares                   INT,
            saves                    INT,
            reach                    INT,
            impressions              INT,
            engagement_rate          FLOAT,
            engagement_score         INT,
            followers_gained         INT,
            caption_length           INT,
            hashtags_count           INT,
            performance_bucket_label VARCHAR(20),
            FOREIGN KEY (account_id) REFERENCES dim_accounts(account_id)
        )
    """)

    # agg_daily_performance — one row per day
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS agg_daily_performance (
            post_date            DATE PRIMARY KEY,
            total_posts          INT,
            avg_likes            FLOAT,
            avg_comments         FLOAT,
            avg_shares           FLOAT,
            avg_engagement_rate  FLOAT,
            viral_count          INT,
            top_category         VARCHAR(50),
            top_media_type       VARCHAR(20),
            created_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    logger.info("  All 3 tables ready")


def load_table(cursor, conn, df: pd.DataFrame, table: str, cols: list):
    """
    Bulk inserts a DataFrame into a MySQL table.

    INSERT IGNORE = if a row with the same PK already exists,
    skip it instead of crashing. This makes the pipeline
    safe to re-run daily without duplicating data.
    """
    # Build the SQL dynamically based on column list
    placeholders = ", ".join(["%s"] * len(cols))
    col_names = ", ".join(cols)
    sql = f"INSERT IGNORE INTO {table} ({col_names}) VALUES ({placeholders})"

    # Convert DataFrame rows to list of tuples
    # MySQL connector needs tuples, not pandas objects
    rows = [tuple(row) for row in df[cols].itertuples(index=False)]

    logger.info(f"  Inserting {len(rows):,} rows into {table}...")
    cursor.executemany(sql, rows)
    conn.commit()
    logger.info(f"  {cursor.rowcount:,} rows inserted into {table}")


def load_data(tables: dict):
    """
    Main load function.
    Receives the 3 DataFrames from transform.py
    and loads them into AWS RDS MySQL in the right order.

    Order matters: dim_accounts first because
    fact_posts has a foreign key pointing to it.
    """
    logger.info("=" * 50)
    logger.info("LOAD PHASE STARTED")
    logger.info("=" * 50)

    conn = None
    cursor = None

    try:
        # Connect to AWS RDS
        logger.info("Connecting to AWS RDS MySQL...")
        conn = get_connection()
        cursor = conn.cursor()
        logger.info("  Connected successfully")

        # Create tables
        create_tables(cursor)
        conn.commit()

        # ── Load dim_accounts first ────────────────
        load_table(
            cursor, conn,
            tables['dim_accounts'],
            'dim_accounts',
            ['account_id', 'account_type', 'follower_count',
             'avg_engagement', 'total_posts']
        )

        # ── Load fact_posts second ─────────────────
        load_table(
            cursor, conn,
            tables['fact_posts'],
            'fact_posts',
            ['post_id', 'account_id', 'media_type', 'content_category',
             'traffic_source', 'has_call_to_action', 'post_datetime',
             'post_date', 'post_hour', 'day_of_week', 'likes', 'comments',
             'shares', 'saves', 'reach', 'impressions', 'engagement_rate',
             'engagement_score', 'followers_gained', 'caption_length',
             'hashtags_count', 'performance_bucket_label']
        )

        # ── Load agg_daily_performance third ───────
        load_table(
            cursor, conn,
            tables['agg_daily_performance'],
            'agg_daily_performance',
            ['post_date', 'total_posts', 'avg_likes', 'avg_comments',
             'avg_shares', 'avg_engagement_rate', 'viral_count',
             'top_category', 'top_media_type']
        )

        logger.info("LOAD PHASE COMPLETE")

    except mysql.connector.Error as e:
        # Catch database errors specifically
        # Never let a pipeline crash silently
        logger.error(f"Database error: {e}")
        raise

    finally:
        # Always close connections — even if something crashed
        # Unclosed connections pile up and crash databases
        if cursor:
            cursor.close()
        if conn:
            conn.close()
        logger.info("Database connection closed")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.FileHandler("logs/pipeline.log"),
            logging.StreamHandler()
        ]
    )

    import sys
    sys.path.append('src')
    from extract import extract_data
    from transform import transform_data

    # Run the full E → T → L pipeline
    raw_df = extract_data("data/Instagram_Analytics.csv")
    tables = transform_data(raw_df)
    load_data(tables)