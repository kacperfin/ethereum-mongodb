from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    db = client[MONGO_DB_NAME]

    """
    1. Modifying documents in different collections (server-side):
    - s_blocks: add gas_utilization (gas_used / gas_limit)
    - s_transactions: add event_count (size of embedded events array)
    """
    blocks_res = db["s_blocks"].update_many(
        {},
        [{"$set": {"gas_utilization": {"$divide": ["$gas_used", "$gas_limit"]}}}],
    )
    print(f"s_blocks modified:       {blocks_res.modified_count:,}")

    tx_res = db["s_transactions"].update_many(
        {},
        [{"$set": {"event_count": {"$size": "$events"}}}],
    )
    print(f"s_transactions modified: {tx_res.modified_count:,}")
