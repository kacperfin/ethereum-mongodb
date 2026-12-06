import time

from pymongo import ASCENDING, DESCENDING, MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME


def get_stages(plan: dict) -> list[str]:
    """Extract stage names (e.g., SORT -> IXSCAN) from MongoDB's winningPlan."""
    if "queryPlan" in plan:
        plan = plan["queryPlan"]
    stages = [plan["stage"]]
    if "inputStage" in plan:
        stages.extend(get_stages(plan["inputStage"]))
    for sub in plan.get("inputStages", []):
        stages.extend(get_stages(sub))
    return stages


def run_explain(label: str, cursor) -> None:
    res = cursor.explain()
    stats = res["executionStats"]
    stages = " -> ".join(get_stages(res["queryPlanner"]["winningPlan"]))
    print(
        f"{label:<30} | "
        f"{stats['executionTimeMillis']:>4} ms | "
        f"ret: {stats['nReturned']:>5,} | "
        f"docs: {stats['totalDocsExamined']:>7,} | "
        f"keys: {stats['totalKeysExamined']:>7,} | "
        f"{stages}"
    )


def benchmark_lookup_and_key_sizes(db) -> None:
    print("=== 1. $lookup (g_miner_summary) & block_number vs block_hash size ===")
    db["s_blocks"].drop_indexes()
    db["s_transactions"].drop_indexes()

    pipeline = [
        {
            "$group": {
                "_id": "$block_number",
                "tx_count": {"$sum": 1},
                "event_count": {"$sum": "$event_count"},
            }
        },
        {
            "$lookup": {
                "from": "s_blocks",
                "localField": "_id",
                "foreignField": "block_number",
                "as": "block",
            }
        },
        {"$unwind": "$block"},
        {
            "$group": {
                "_id": "$block.miner",
                "blocks_mined": {"$sum": 1},
                "total_txs": {"$sum": "$tx_count"},
                "total_events": {"$sum": "$event_count"},
            }
        },
    ]

    t0 = time.perf_counter()
    list(db["s_transactions"].aggregate(pipeline))
    print(
        f"g_miner_summary (no index):               {(time.perf_counter() - t0) * 1000:.1f} ms"
    )

    db["s_blocks"].create_index([("block_number", ASCENDING)], unique=True)
    t0 = time.perf_counter()
    list(db["s_transactions"].aggregate(pipeline))
    print(
        f"g_miner_summary (s_blocks.block_number):  {(time.perf_counter() - t0) * 1000:.1f} ms"
    )

    # Compare index size of Int64 (block_number) vs 66-byte String (block_hash) on 183K docs
    db["s_transactions"].create_index(
        [("block_number", ASCENDING)], name="idx_block_number"
    )
    db["s_transactions"].create_index(
        [("block_hash", ASCENDING)], name="idx_block_hash"
    )
    sizes = db.command("collStats", "s_transactions")["indexSizes"]
    print(
        f"Index size on s_transactions -> block_number: {sizes['idx_block_number'] / 1024:.1f} KB"
    )
    print(
        f"Index size on s_transactions -> block_hash:   {sizes['idx_block_hash'] / 1024:.1f} KB"
    )


def benchmark_simple_vs_compound(db) -> None:
    print("\n=== 2. Simple vs. Compound Index (find + sort on s_transactions) ===")
    db["s_transactions"].drop_indexes()

    # Pick an active sender so the sort actually has work to do
    top_sender = next(
        db["s_transactions"].aggregate(
            [
                {"$group": {"_id": "$from_address", "cnt": {"$sum": 1}}},
                {"$sort": {"cnt": -1}},
                {"$limit": 1},
            ]
        )
    )["_id"]

    query = {"from_address": top_sender}
    sort_spec = [("block_number", DESCENDING)]

    # 1. No index -> COLLSCAN + in-memory SORT
    run_explain("No index", db["s_transactions"].find(query).sort(sort_spec))

    # 2. Simple index -> IXSCAN + in-memory SORT
    db["s_transactions"].create_index([("from_address", ASCENDING)])
    run_explain(
        "Simple (from_address)", db["s_transactions"].find(query).sort(sort_spec)
    )

    # 3. Compound index -> IXSCAN only (SORT eliminated)
    db["s_transactions"].drop_indexes()
    db["s_transactions"].create_index(
        [("from_address", ASCENDING), ("block_number", DESCENDING)]
    )
    run_explain(
        "Compound (from_addr, block)",
        db["s_transactions"].find(query).sort(sort_spec),
    )


def benchmark_multikey(db) -> None:
    print("\n=== 3. Multikey Index on Nested Array (events.address) ===")
    db["s_transactions"].drop_indexes()

    # Smart contract from the dataset
    contract = "0x30a88bf894d1b806125a23ebf23d715496fd7102"
    query = {"events.address": contract}

    # 1. No index -> COLLSCAN across all 183K transactions
    run_explain("No index", db["s_transactions"].find(query))

    # 2. Multikey index -> IXSCAN directly into nested events array
    db["s_transactions"].create_index([("events.address", ASCENDING)])
    run_explain("Multikey (events.address)", db["s_transactions"].find(query))


def main() -> None:
    with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
        db = client[MONGO_DB_NAME]
        benchmark_lookup_and_key_sizes(db)
        benchmark_simple_vs_compound(db)
        benchmark_multikey(db)


if __name__ == "__main__":
    main()
