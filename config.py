import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()


def _getenv(key: str) -> str:
    value = os.getenv(key)
    if value is None:
        raise ValueError(f"Environment variable {key} is not set")

    return value


# MongoDB

MONGO_INITDB_ROOT_USERNAME = _getenv("MONGO_INITDB_ROOT_USERNAME")
MONGO_INITDB_ROOT_PASSWORD = _getenv("MONGO_INITDB_ROOT_PASSWORD")

MONGO_HOST_PORT = _getenv("MONGO_HOST_PORT")

MONGO_ADMIN_CONN_STRING = f"mongodb://{MONGO_INITDB_ROOT_USERNAME}:{MONGO_INITDB_ROOT_PASSWORD}@localhost:{MONGO_HOST_PORT}/?authSource=admin&directConnection=true"

MONGO_DB_NAME = "ethereum"

# Paths

RAW_FILES_PATH = Path(__file__).resolve().parent / "raw_files"


def get_raw_file_path(file_name: str | Path) -> Path:
    return RAW_FILES_PATH / file_name
