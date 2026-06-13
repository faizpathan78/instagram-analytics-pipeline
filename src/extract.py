import pandas as pd
import logging
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("logs/pipeline.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


def extract_data(filepath: str) -> pd.DataFrame:
    logger.info("=" * 50)
    logger.info("EXTRACT PHASE STARTED")
    logger.info("=" * 50)

    if not Path(filepath).exists():
        logger.error(f"File not found: {filepath}")
        raise FileNotFoundError(f"Cannot find {filepath}")

    logger.info(f"Reading file: {filepath}")
    df = pd.read_csv(filepath)

    logger.info(f"Rows extracted    : {len(df):,}")
    logger.info(f"Columns extracted : {len(df.columns)}")
    logger.info(f"Columns           : {list(df.columns)}")
    logger.info(f"Memory usage      : {df.memory_usage(deep=True).sum() / 1024:.1f} KB")

    null_counts = df.isnull().sum()
    nulls_found = null_counts[null_counts > 0]
    if len(nulls_found) > 0:
        logger.warning(f"Nulls found:\n{nulls_found}")
    else:
        logger.info("Null check PASSED — no missing values")

    logger.info("EXTRACT PHASE COMPLETE")
    return df


if __name__ == "__main__":
    DATA_PATH = "data/Instagram_Analytics.csv"
    df = extract_data(DATA_PATH)
    print("\nFirst 3 rows:")
    print(df.head(3).to_string())