from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME


def top_10_smart_contracts_by_count_of_emitted_events(db) -> None:
    """
    NESTED DOCUMENTS (no $lookup):
    Top 10 most active smart contracts by total emitted events, combining
    a nested field (events.address) with a parent field (gas_price).
    """
    pipeline = [
        {"$unwind": "$events"},
        {
            "$group": {
                "_id": "$events.address",
                "event_count": {"$sum": 1},
                "avg_gas_price": {"$avg": "$gas_price"},
            }
        },
        {"$sort": {"event_count": -1}},
        {"$limit": 10},
    ]

    print("--- 1. Nested Documents: Top 10 Most Active Smart Contracts ---")
    for doc in db["s_transactions"].aggregate(pipeline):
        print(
            f"{doc['_id']} | "
            f"events: {doc['event_count']:>6,} | "
            f"avg_gas_price: {doc['avg_gas_price'] / 1e9:.3f} Gwei"
        )


def top_10_blocks_by_count_of_emitted_events(db) -> None:
    """
    REFERENCES ($lookup):
    Find the 10 blocks with the most emitted events, then join s_blocks
    via block_number to fetch each block's miner and gas_used.
    """
    pipeline = [
        {
            "$group": {
                "_id": "$block_number",
                "tx_count": {"$sum": 1},
                "total_events": {"$sum": {"$size": "$events"}},
            }
        },
        {"$sort": {"total_events": -1}},
        {"$limit": 10},
        {
            "$lookup": {
                "from": "s_blocks",
                "localField": "_id",
                "foreignField": "block_number",
                "as": "block",
            }
        },
        {"$unwind": "$block"},
    ]

    print("\n--- 2. References ($lookup): Top 10 Blocks by Event Count ---")
    for doc in db["s_transactions"].aggregate(pipeline):
        block = doc["block"]
        print(
            f"block {doc['_id']} | "
            f"txs: {doc['tx_count']:>4} | "
            f"events: {doc['total_events']:>5,} | "
            f"gas_used: {block['gas_used']:>10,} | "
            f"miner: {block['miner']}"
        )


def main() -> None:
    with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
        db = client[MONGO_DB_NAME]
        top_10_smart_contracts_by_count_of_emitted_events(db)
        top_10_blocks_by_count_of_emitted_events(db)


if __name__ == "__main__":
    main()
