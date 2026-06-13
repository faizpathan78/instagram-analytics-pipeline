import mysql.connector
import pandas as pd
import logging
import os
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("logs/pipeline.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


def get_connection():
    return mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT")),
        database=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD")
    )


def run_query(cursor, title: str, sql: str) -> pd.DataFrame:
    """
    Runs a SQL query and returns results as a DataFrame.
    Logs the question we're answering and how many rows came back.
    """
    logger.info(f"Running: {title}")
    cursor.execute(sql)
    rows = cursor.fetchall()
    cols = [desc[0] for desc in cursor.description]
    df = pd.DataFrame(rows, columns=cols)
    logger.info(f"  → {len(df)} rows returned")
    return df


def run_analytics():
    logger.info("=" * 50)
    logger.info("ANALYTICS PHASE STARTED")
    logger.info("=" * 50)

    conn = get_connection()
    cursor = conn.cursor()

    results = {}

    # ── Query 1 ───────────────────────────────────
    # Business question: Which content category drives
    # the most viral posts? Helps decide what to create.
    results['q1_viral_by_category'] = run_query(cursor,
        "Q1: Viral posts by content category",
        """
        SELECT
            content_category,
            COUNT(*) AS total_posts,
            SUM(CASE WHEN performance_bucket_label = 'viral' THEN 1 ELSE 0 END) AS viral_posts,
            ROUND(
                SUM(CASE WHEN performance_bucket_label = 'viral' THEN 1 ELSE 0 END)
                / COUNT(*) * 100, 2
            ) AS viral_rate_pct
        FROM fact_posts
        GROUP BY content_category
        ORDER BY viral_rate_pct DESC
        """
    )

    # ── Query 2 ───────────────────────────────────
    # Business question: What hour of day gets the
    # highest engagement? Tells you when to post.
    results['q2_best_hour_to_post'] = run_query(cursor,
        "Q2: Best hour of day to post",
        """
        SELECT
            post_hour,
            COUNT(*) AS total_posts,
            ROUND(AVG(engagement_rate), 4) AS avg_engagement_rate,
            ROUND(AVG(engagement_score), 1) AS avg_engagement_score
        FROM fact_posts
        GROUP BY post_hour
        ORDER BY avg_engagement_score DESC
        LIMIT 10
        """
    )

    # ── Query 3 ───────────────────────────────────
    # Business question: Reels vs Images vs Carousels
    # Which media type actually performs best?
    results['q3_media_type_performance'] = run_query(cursor,
        "Q3: Media type performance comparison",
        """
        SELECT
            media_type,
            COUNT(*) AS total_posts,
            ROUND(AVG(likes), 1) AS avg_likes,
            ROUND(AVG(comments), 1) AS avg_comments,
            ROUND(AVG(shares), 1) AS avg_shares,
            ROUND(AVG(engagement_score), 1) AS avg_engagement_score,
            SUM(CASE WHEN performance_bucket_label = 'viral' THEN 1 ELSE 0 END) AS viral_count
        FROM fact_posts
        GROUP BY media_type
        ORDER BY avg_engagement_score DESC
        """
    )

    # ── Query 4 ───────────────────────────────────
    # Business question: Do posts with a Call To Action
    # actually get more engagement? Proves CTA value.
    results['q4_cta_impact'] = run_query(cursor,
        "Q4: Impact of Call-To-Action on engagement",
        """
        SELECT
            has_call_to_action,
            COUNT(*) AS total_posts,
            ROUND(AVG(likes), 1) AS avg_likes,
            ROUND(AVG(comments), 1) AS avg_comments,
            ROUND(AVG(shares), 1) AS avg_shares,
            ROUND(AVG(engagement_score), 1) AS avg_engagement_score,
            ROUND(AVG(followers_gained), 1) AS avg_followers_gained
        FROM fact_posts
        GROUP BY has_call_to_action
        ORDER BY avg_engagement_score DESC
        """
    )

    # ── Query 5 ───────────────────────────────────
    # Business question: Which accounts drive the most
    # total reach? Identifies top performing accounts.
    results['q5_top_accounts_by_reach'] = run_query(cursor,
        "Q5: Top 10 accounts by total reach",
        """
        SELECT
            f.account_id,
            d.account_type,
            d.follower_count,
            d.total_posts,
            SUM(f.reach) AS total_reach,
            SUM(f.impressions) AS total_impressions,
            ROUND(AVG(f.engagement_score), 1) AS avg_engagement_score
        FROM fact_posts f
        JOIN dim_accounts d ON f.account_id = d.account_id
        GROUP BY f.account_id, d.account_type, d.follower_count, d.total_posts
        ORDER BY total_reach DESC
        LIMIT 10
        """
    )

    cursor.close()
    conn.close()

    # ── Print & Export results ─────────────────────
    logger.info("=" * 50)
    logger.info("RESULTS")
    logger.info("=" * 50)

    for name, df in results.items():
        print(f"\n{'='*55}")
        print(f"  {name.upper()}")
        print(f"{'='*55}")
        print(df.to_string(index=False))

        # Export each result to CSV in output/ folder
        output_path = f"output/{name}.csv"
        df.to_csv(output_path, index=False)
        logger.info(f"  Saved to {output_path}")

    logger.info("ANALYTICS PHASE COMPLETE")
    logger.info("All results exported to output/ folder")


if __name__ == "__main__":
    run_analytics()