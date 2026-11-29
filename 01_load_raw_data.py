import json
import logging

from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME, get_raw_file_path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(filename)s: %(message)s",
    datefmt="%H:%M:%S",
)

logger = logging.getLogger(__name__)


BATCH_SIZE = 5000

FILES_TO_LOAD = {
    get_raw_file_path("transactions.json"): "raw_transactions",
    get_raw_file_path("decoded_events.json"): "raw_decoded_events",
    get_raw_file_path("blocks.json"): "raw_blocks",
}

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    db = client[MONGO_DB_NAME]

    for file_path, collection_name in FILES_TO_LOAD.items():
        batch = []
        count_inserted = 0

        collection = db[collection_name]

        with open(file_path, "r", encoding="utf-8") as file:
            for line in file:
                line = line.strip()

                doc = json.loads(line)
                batch.append(doc)

                if len(batch) >= BATCH_SIZE:
                    collection.insert_many(batch, ordered=False)
                    count_inserted += len(batch)
                    batch.clear()

        if batch:
            collection.insert_many(batch, ordered=False)
            count_inserted += len(batch)
            batch.clear()

        logger.info(f"Inserted {count_inserted} documents into {collection_name}")
