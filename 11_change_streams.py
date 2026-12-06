import threading
import time

from bson.decimal128 import Decimal128
from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

TEN_ETH_WEI = Decimal128("10000000000000000000")  # 10 ETH in wei


def simulate_incoming_txs() -> None:
    """Insert one small tx (should be ignored) and one whale tx (should trigger alert)."""
    time.sleep(0.5)  # Give the change stream a moment to start watching
    with MongoClient(MONGO_ADMIN_CONN_STRING) as writer:
        txs = writer[MONGO_DB_NAME]["s_transactions"]

        print("[Writer] Inserting 0.5 ETH transfer...")
        txs.insert_one(
            {
                "transaction_hash": "0xtest_small",
                "from_address": "0xaaa",
                "to_address": "0xbbb",
                "value_lossless": Decimal128("500000000000000000"),  # 0.5 ETH
            }
        )

        print("[Writer] Inserting 25 ETH whale transfer...")
        txs.insert_one(
            {
                "transaction_hash": "0xtest_whale",
                "from_address": "0xccc",
                "to_address": "0xddd",
                "value_lossless": Decimal128("25000000000000000000"),  # 25 ETH
            }
        )


def main() -> None:
    # Server-side filter: only push inserts with value >= 10 ETH
    pipeline = [
        {
            "$match": {
                "operationType": "insert",
                "fullDocument.value_lossless": {"$gte": TEN_ETH_WEI},
            }
        }
    ]

    with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
        txs = client[MONGO_DB_NAME]["s_transactions"]

        writer_thread = threading.Thread(target=simulate_incoming_txs, daemon=True)

        try:
            with txs.watch(pipeline) as stream:
                print("[Listener] Watching s_transactions for transfers >= 10 ETH...")
                writer_thread.start()

                for event in stream:
                    doc = event["fullDocument"]
                    eth = float(doc["value_lossless"].to_decimal()) / 1e18
                    print(
                        f"[ALERT] {doc['transaction_hash']} | "
                        f"{doc['from_address']} -> {doc['to_address']} ({eth:.2f} ETH)"
                    )
                    break  # Stop after catching the whale tx
        finally:
            writer_thread.join()
            txs.delete_many(
                {"transaction_hash": {"$in": ["0xtest_small", "0xtest_whale"]}}
            )


if __name__ == "__main__":
    main()
