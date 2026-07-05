from pathlib import Path

# -----------------------------
# Project Root Directory
# -----------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# -----------------------------
# Data Directories
# -----------------------------
RAW_DATA_PATH = PROJECT_ROOT / "data" / "raw"
BRONZE_DATA_PATH = PROJECT_ROOT / "data" / "bronze"
SILVER_DATA_PATH = PROJECT_ROOT / "data" / "silver"
GOLD_DATA_PATH = PROJECT_ROOT / "data" / "gold"

# -----------------------------
# PostgreSQL Configuration
# -----------------------------
DB_HOST = "localhost"
DB_PORT = "5432"
DB_NAME = "retailpulse"
DB_USER = "postgres"

# Password later add karenge
DB_PASSWORD = "1234"

# -----------------------------
# Application Name
# -----------------------------
APP_NAME = "RetailPulse"