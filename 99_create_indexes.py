import logging

from pymongo import ASCENDING, MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(filename)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    db = client[MONGO_DB_NAME]

    logger.info("Creating indexes on blocks and transactions...")

    # Blocks
    db["blocks"].create_index([("block_number", ASCENDING)], unique=True)
    db["blocks"].create_index([("block_timestamp", ASCENDING)])

    # Transactions
    db["transactions"].create_index(
        [("block_number", ASCENDING), ("transaction_index", ASCENDING)],
        unique=True,
    )
    db["transactions"].create_index([("block_timestamp", ASCENDING)])

    logger.info("Indexes created.")
