from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    db = client[MONGO_DB_NAME]

    """
    2. Procedure-like pipeline (queries, joins, aggregates, and writes):
    Computes stats per block builder (miner) from s_transactions + s_blocks
    and upserts the results into g_miner_summary using $merge.
    """
    pipeline = [
        # 1. Count transactions and events per block
        {
            "$group": {
                "_id": "$block_number",
                "tx_count": {"$sum": 1},
                "event_count": {"$sum": "$event_count"},
            }
        },
        # 2. Join s_blocks to get each block's miner and gas_utilization
        {
            "$lookup": {
                "from": "s_blocks",
                "localField": "_id",
                "foreignField": "block_number",
                "as": "block",
            }
        },
        {"$unwind": "$block"},
        # 3. Roll up totals per miner
        {
            "$group": {
                "_id": "$block.miner",
                "blocks_mined": {"$sum": 1},
                "total_txs": {"$sum": "$tx_count"},
                "total_events": {"$sum": "$event_count"},
                "avg_gas_utilization": {"$avg": "$block.gas_utilization"},
            }
        },
        # 4. Upsert into the Gold summary collection
        {
            "$merge": {
                "into": "g_miner_summary",
                "on": "_id",
                "whenMatched": "merge",
                "whenNotMatched": "insert",
            }
        },
    ]

    db["s_transactions"].aggregate(pipeline)

    print("\n--- Top 5 Miners (g_miner_summary) ---")
    for doc in db["g_miner_summary"].find().sort("blocks_mined", -1).limit(5):
        print(
            f"{doc['_id']} | "
            f"blocks: {doc['blocks_mined']:>3} | "
            f"txs: {doc['total_txs']:>6,} | "
            f"events: {doc['total_events']:>7,} | "
            f"avg_gas_util: {doc['avg_gas_utilization'] * 100:.1f}%"
        )
