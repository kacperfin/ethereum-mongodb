import logging

from pymongo import ASCENDING, MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(filename)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


def safe_convert(ref: str, to_type: str) -> dict:
    """Convert a field to a BSON type; keep omitted if missing, or unchanged on error."""
    return {
        "$cond": {
            "if": {"$eq": [{"$type": ref}, "missing"]},
            "then": "$$REMOVE",
            "else": {
                "$convert": {
                    "input": ref,
                    "to": to_type,
                    "onError": ref,
                    "onNull": "$$REMOVE",
                }
            },
        }
    }


def parse_bq_timestamp(ref: str) -> dict:
    """Convert BigQuery 'YYYY-MM-DD HH:MM:SS UTC' strings to BSON Date."""
    return {
        "$cond": {
            "if": {"$eq": [{"$type": ref}, "missing"]},
            "then": "$$REMOVE",
            "else": {
                "$convert": {
                    "input": {
                        "$replaceOne": {
                            "input": ref,
                            "find": " UTC",
                            "replacement": "Z",
                        }
                    },
                    "to": "date",
                    "onError": ref,
                    "onNull": "$$REMOVE",
                }
            },
        }
    }


def transform_blocks(db) -> None:
    logger.info("Transforming raw_blocks -> s_blocks...")

    pipeline = [
        {
            "$set": {
                "block_timestamp": parse_bq_timestamp("$block_timestamp"),
                "block_number": safe_convert("$block_number", "long"),
                "size": safe_convert("$size", "long"),
                "gas_limit": safe_convert("$gas_limit", "long"),
                "gas_used": safe_convert("$gas_used", "long"),
                "base_fee_per_gas": safe_convert("$base_fee_per_gas", "long"),
                "transaction_count": safe_convert("$transaction_count", "int"),
                "withdrawals": {
                    "$cond": {
                        "if": {"$isArray": "$withdrawals"},
                        "then": {
                            "$map": {
                                "input": "$withdrawals",
                                "as": "w",
                                "in": {
                                    "$mergeObjects": [
                                        "$$w",
                                        {
                                            "index": safe_convert("$$w.index", "long"),
                                            "validator_index": safe_convert(
                                                "$$w.validator_index", "long"
                                            ),
                                            "amount": safe_convert(
                                                "$$w.amount", "long"
                                            ),
                                            "amount_lossless": safe_convert(
                                                "$$w.amount_lossless", "decimal"
                                            ),
                                        },
                                    ]
                                },
                            }
                        },
                        "else": "$$REMOVE",
                    }
                },
            }
        },
        {"$out": "s_blocks"},
    ]

    db["raw_blocks"].aggregate(pipeline, allowDiskUse=True)
    logger.info("Finished building s_blocks collection.")


def transform_transactions(db) -> None:
    logger.info(
        "Creating temporary join index on raw_decoded_events.transaction_hash..."
    )
    db["raw_decoded_events"].create_index([("transaction_hash", ASCENDING)])

    logger.info(
        "Transforming raw_transactions + raw_decoded_events -> s_transactions..."
    )

    pipeline = [
        {
            "$lookup": {
                "from": "raw_decoded_events",
                "localField": "transaction_hash",
                "foreignField": "transaction_hash",
                "pipeline": [
                    {"$set": {"log_index": safe_convert("$log_index", "int")}},
                    {"$sort": {"log_index": 1}},
                    {
                        "$unset": [
                            "_id",
                            "block_hash",
                            "block_number",
                            "block_timestamp",
                            "transaction_hash",
                            "transaction_index",
                        ]
                    },
                ],
                "as": "events",
            }
        },
        {
            "$set": {
                "block_number": safe_convert("$block_number", "long"),
                "block_timestamp": parse_bq_timestamp("$block_timestamp"),
                "transaction_index": safe_convert("$transaction_index", "int"),
                "nonce": safe_convert("$nonce", "long"),
                "value_lossless": safe_convert("$value_lossless", "decimal"),
                "gas": safe_convert("$gas", "long"),
                "gas_price": safe_convert("$gas_price", "long"),
                "max_fee_per_gas": safe_convert("$max_fee_per_gas", "long"),
                "max_priority_fee_per_gas": safe_convert(
                    "$max_priority_fee_per_gas", "long"
                ),
                "transaction_type": safe_convert("$transaction_type", "int"),
                "chain_id": safe_convert("$chain_id", "int"),
            }
        },
        {"$out": "s_transactions"},
    ]

    db["raw_transactions"].aggregate(pipeline, allowDiskUse=True)
    logger.info("Finished building s_transactions collection.")


def verify_counts(db) -> None:
    raw_blocks_cnt = db["raw_blocks"].count_documents({})
    blocks_cnt = db["s_blocks"].count_documents({})

    raw_tx_cnt = db["raw_transactions"].count_documents({})
    tx_cnt = db["s_transactions"].count_documents({})

    raw_events_cnt = db["raw_decoded_events"].count_documents({})
    nested_events_res = list(
        db["s_transactions"].aggregate(
            [{"$group": {"_id": None, "total": {"$sum": {"$size": "$events"}}}}]
        )
    )
    nested_events_cnt = nested_events_res[0]["total"] if nested_events_res else 0

    logger.info("Blocks:       raw=%d | transformed=%d", raw_blocks_cnt, blocks_cnt)
    logger.info("Transactions: raw=%d | transformed=%d", raw_tx_cnt, tx_cnt)
    logger.info("Events:       raw=%d | nested=%d", raw_events_cnt, nested_events_cnt)

    assert raw_blocks_cnt == blocks_cnt, "Block count mismatch!"
    assert raw_tx_cnt == tx_cnt, "Transaction count mismatch!"
    assert raw_events_cnt == nested_events_cnt, "Nested event count mismatch!"
    logger.info("Verification passed: all counts match.")


def main() -> None:
    with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
        db = client[MONGO_DB_NAME]

        transform_blocks(db)
        transform_transactions(db)
        verify_counts(db)


if __name__ == "__main__":
    main()
