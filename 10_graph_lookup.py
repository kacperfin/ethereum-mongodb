from pymongo import ASCENDING, MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    db = client[MONGO_DB_NAME]
    txs = db["s_transactions"]

    # 1. Index connectToField so each recursive hop uses IXSCAN instead of COLLSCAN
    txs.create_index([("from_address", ASCENDING)])

    # 2. Pick a starting ETH transfer whose recipient also sent 1-5 ETH transfers
    #    (avoids dead-end wallets and giant exchange hubs)
    seed = next(
        txs.aggregate(
            [
                {"$match": {"value_lossless": {"$gt": 0}, "to_address": {"$ne": None}}},
                {"$limit": 500},
                {
                    "$lookup": {
                        "from": "s_transactions",
                        "localField": "to_address",
                        "foreignField": "from_address",
                        "pipeline": [
                            {"$match": {"value_lossless": {"$gt": 0}}},
                            {"$limit": 6},
                        ],
                        "as": "next_hops",
                    }
                },
                {
                    "$match": {
                        "next_hops.0": {"$exists": True},
                        "next_hops.5": {"$exists": False},
                    }
                },
                {"$limit": 1},
            ]
        )
    )

    # 3. Recursive graph traversal: A -> B (seed), then B -> C (hop 0), C -> D (hop 1)
    pipeline = [
        {"$match": {"transaction_hash": seed["transaction_hash"]}},
        {
            "$graphLookup": {
                "from": "s_transactions",
                "startWith": "$to_address",  # start from wallet B
                "connectFromField": "to_address",  # take recipient of each hop...
                "connectToField": "from_address",  # ...and match as sender of next hop
                "as": "downstream_txs",  # store all found edges in this array
                "maxDepth": 1,  # 0 = B->C only; 1 = B->C and C->D
                "depthField": "hop",  # tag each tx with its hop number
                "restrictSearchWithMatch": {
                    "value_lossless": {"$gt": 0}  # follow only actual ETH transfers
                },
            }
        },
    ]

    result = next(txs.aggregate(pipeline))

    seed_eth = float(result["value_lossless"].to_decimal()) / 1e18
    print(
        f"Seed (A -> B) | block {result['block_number']} | "
        f"{result['from_address']} -> {result['to_address']} ({seed_eth:.6f} ETH)"
    )

    print(f"\nDownstream transfers found: {len(result['downstream_txs'])}")
    for tx in sorted(
        result["downstream_txs"], key=lambda x: (x["hop"], x["block_number"])
    ):
        eth = float(tx["value_lossless"].to_decimal()) / 1e18
        print(
            f"  hop {tx['hop'] + 1} | block {tx['block_number']} | "
            f"{tx['from_address']} -> {tx['to_address']} ({eth:.6f} ETH)"
        )
