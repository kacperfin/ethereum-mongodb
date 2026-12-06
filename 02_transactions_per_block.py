from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    db = client[MONGO_DB_NAME]

    total_blocks = db["raw_blocks"].count_documents({})
    total_tx = db["raw_transactions"].count_documents({})

    stats = next(
        iter(
            db["raw_transactions"].aggregate(
                [
                    {"$group": {"_id": "$block_number", "tx_count": {"$sum": 1}}},
                    {
                        "$group": {
                            "_id": None,
                            "blocks_with_tx": {"$sum": 1},
                            "min_tx": {"$min": "$tx_count"},
                            "max_tx": {"$max": "$tx_count"},
                            "avg_non_empty": {"$avg": "$tx_count"},
                        }
                    },
                ]
            )
        )
    )

    print(f"Total blocks:               {total_blocks:,}")
    print(f"Total transactions:         {total_tx:,}")
    print(f"Empty blocks (0 tx):        {total_blocks - stats['blocks_with_tx']:,}")
    print(f"Overall avg tx / block:     {total_tx / total_blocks:.2f}")
    print(
        f"Non-empty blocks min/avg/max: {stats['min_tx']} / {stats['avg_non_empty']:.2f} / {stats['max_tx']}"
    )
