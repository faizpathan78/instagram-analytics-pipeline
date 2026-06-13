import pandas as pd
import logging
from pathlib import Path

logger = logging.getLogger(__name__)


def transform_data(df: pd.DataFrame) -> dict:
    """
    Takes raw extracted DataFrame.
    Returns a dictionary with 3 clean DataFrames
    ready to load into MySQL.

    Industry pattern: transform() never reads files
    and never touches the database. It only reshapes data.
    """
    logger.info("=" * 50)
    logger.info("TRANSFORM PHASE STARTED")
    logger.info(f"Input rows: {len(df):,}")
    logger.info("=" * 50)

    # ── Step 1: Fix data types ─────────────────────
    # pandas read everything as generic types
    # We tell it exactly what each column really is
    logger.info("Step 1: Fixing data types...")

    # Convert datetime strings to actual datetime objects
    # This lets MySQL store them as DATETIME, not plain text
    df['post_datetime'] = pd.to_datetime(df['post_datetime'])
    df['post_date'] = pd.to_datetime(df['post_date']).dt.date

    # Ensure numeric columns are correct types
    df['likes'] = df['likes'].astype(int)
    df['comments'] = df['comments'].astype(int)
    df['shares'] = df['shares'].astype(int)
    df['saves'] = df['saves'].astype(int)
    df['reach'] = df['reach'].astype(int)
    df['impressions'] = df['impressions'].astype(int)
    df['engagement_rate'] = df['engagement_rate'].astype(float)
    df['follower_count'] = df['follower_count'].astype(int)
    df['has_call_to_action'] = df['has_call_to_action'].astype(bool)

    # Clean string columns — strip whitespace
    # Real data always has accidental spaces
    for col in ['account_type', 'media_type', 'content_category',
                'traffic_source', 'performance_bucket_label']:
        df[col] = df[col].str.strip().str.lower()

    logger.info("  Data types fixed")

    # ── Step 2: Add engineered column ─────────────
    # engagement_score = a weighted score we CALCULATE
    # This column does NOT exist in the raw CSV
    # We are adding business value through transformation
    # Formula used by real social media analysts:
    # likes=1pt, comments=3pts (high intent), shares=5pts (viral signal), saves=4pts
    logger.info("Step 2: Engineering engagement_score column...")

    df['engagement_score'] = (
        df['likes'] * 1 +
        df['comments'] * 3 +
        df['shares'] * 5 +
        df['saves'] * 4
    )

    logger.info(f"  engagement_score — min: {df['engagement_score'].min()}, "
                f"max: {df['engagement_score'].max()}, "
                f"mean: {df['engagement_score'].mean():.1f}")

    # ── Step 3: Build dim_accounts ─────────────────
    # One row per unique account
    # We aggregate stats across all their posts
    logger.info("Step 3: Building dim_accounts...")

    dim_accounts = (
        df.groupby('account_id')
        .agg(
            account_type=('account_type', 'first'),
            follower_count=('follower_count', 'max'),
            avg_engagement_rate=('engagement_rate', 'mean'),
            total_posts=('post_id', 'count')
        )
        .reset_index()
        .rename(columns={'avg_engagement_rate': 'avg_engagement'})
    )
    dim_accounts['avg_engagement'] = dim_accounts['avg_engagement'].round(4)

    logger.info(f"  dim_accounts rows: {len(dim_accounts):,} unique accounts")

    # ── Step 4: Build fact_posts ───────────────────
    # One row per post — keep all columns we need
    logger.info("Step 4: Building fact_posts...")

    fact_posts = df[[
        'post_id', 'account_id', 'media_type', 'content_category',
        'traffic_source', 'has_call_to_action', 'post_datetime',
        'post_date', 'post_hour', 'day_of_week',
        'likes', 'comments', 'shares', 'saves',
        'reach', 'impressions', 'engagement_rate',
        'engagement_score', 'followers_gained',
        'caption_length', 'hashtags_count',
        'performance_bucket_label'
    ]].copy()

    logger.info(f"  fact_posts rows: {len(fact_posts):,}")

    # ── Step 5: Build agg_daily_performance ────────
    # Pre-aggregate by day — dashboards use this
    # instead of summing 30k rows every time
    logger.info("Step 5: Building agg_daily_performance...")

    agg_daily = (
        df.groupby('post_date')
        .agg(
            total_posts=('post_id', 'count'),
            avg_likes=('likes', 'mean'),
            avg_comments=('comments', 'mean'),
            avg_shares=('shares', 'mean'),
            avg_engagement_rate=('engagement_rate', 'mean'),
            viral_count=('performance_bucket_label',
                         lambda x: (x == 'viral').sum()),
            top_category=('content_category',
                          lambda x: x.value_counts().index[0]),
            top_media_type=('media_type',
                            lambda x: x.value_counts().index[0])
        )
        .reset_index()
    )

    # Round float columns to 4 decimal places
    for col in ['avg_likes', 'avg_comments', 'avg_shares', 'avg_engagement_rate']:
        agg_daily[col] = agg_daily[col].round(4)

    logger.info(f"  agg_daily rows: {len(agg_daily):,} unique days")

    # ── Step 6: Final validation ───────────────────
    logger.info("Step 6: Final validation...")
    logger.info(f"  dim_accounts : {len(dim_accounts):>6,} rows | "
                f"{len(dim_accounts.columns)} cols")
    logger.info(f"  fact_posts   : {len(fact_posts):>6,} rows | "
                f"{len(fact_posts.columns)} cols")
    logger.info(f"  agg_daily    : {len(agg_daily):>6,} rows | "
                f"{len(agg_daily.columns)} cols")
    logger.info("TRANSFORM PHASE COMPLETE")

    # Return all 3 tables as a dictionary
    # The load script will receive this and insert each one
    return {
        'dim_accounts': dim_accounts,
        'fact_posts': fact_posts,
        'agg_daily_performance': agg_daily
    }


if __name__ == "__main__":
    # Setup logging when running standalone
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.FileHandler("logs/pipeline.log"),
            logging.StreamHandler()
        ]
    )

    # Import extract so we can test the full E→T flow
    import sys
    sys.path.append('src')
    from extract import extract_data

    raw_df = extract_data("data/Instagram_Analytics.csv")
    tables = transform_data(raw_df)

    # Show a sample from each table
    for name, df in tables.items():
        print(f"\n{'='*50}")
        print(f"TABLE: {name} — {len(df):,} rows")
        print(df.head(3).to_string())