from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    db = client[MONGO_DB_NAME]

    total_tx = db["raw_transactions"].count_documents({})
    total_events = db["raw_decoded_events"].count_documents({})

    stats = next(
        iter(
            db["raw_decoded_events"].aggregate(
                [
                    {
                        "$group": {
                            "_id": "$transaction_hash",
                            "event_count": {"$sum": 1},
                        }
                    },
                    {
                        "$group": {
                            "_id": None,
                            "tx_with_events": {"$sum": 1},
                            "min_events": {"$min": "$event_count"},
                            "max_events": {"$max": "$event_count"},
                            "avg_non_empty": {"$avg": "$event_count"},
                        }
                    },
                ]
            )
        )
    )

    print(f"Total transactions:            {total_tx:,}")
    print(f"Total decoded events:          {total_events:,}")
    print(f"Transactions with 0 events:    {total_tx - stats['tx_with_events']:,}")
    print(f"Overall avg events / tx:       {total_events / total_tx:.2f}")
    print(
        f"Non-empty tx min/avg/max:      {stats['min_events']} / {stats['avg_non_empty']:.2f} / {stats['max_events']}"
    )
