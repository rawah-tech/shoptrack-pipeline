from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LANDING_DIR = PROJECT_ROOT / "data" / "landing"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
VALIDATED_DIR = PROCESSED_DIR / "validated"

EXPECTED_FILES = [
    "sales_north.csv",
    "sales_south.csv",
    "sales_west.csv",
]

TARGET_DB_NAME = "shoptrack_warehouse"
TARGET_DB_USER = "shoptrack_user"
TARGET_DB_PASSWORD = "ShopTrack123!"
TARGET_DB_HOST = "127.0.0.1"
TARGET_DB_PORT = 5432

TARGET_DB_URI = (
    f"postgresql+psycopg2://{TARGET_DB_USER}:{TARGET_DB_PASSWORD}"
    f"@{TARGET_DB_HOST}:{TARGET_DB_PORT}/{TARGET_DB_NAME}"
)