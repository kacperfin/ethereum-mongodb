import logging

from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(filename)s: %(message)s",
    datefmt="%H:%M:%S",
)

logger = logging.getLogger(__name__)

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    client.drop_database(MONGO_DB_NAME)

logger.info(f"Dropped database {MONGO_DB_NAME}")
