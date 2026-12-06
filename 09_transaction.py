from pymongo import MongoClient

from config import MONGO_ADMIN_CONN_STRING, MONGO_DB_NAME

BLOCK_NUM = 99_999_999

with MongoClient(MONGO_ADMIN_CONN_STRING) as client:
    db = client[MONGO_DB_NAME]

    # 1. WITHOUT transaction: insert block, fail before next step -> block stays in DB
    try:
        db["s_blocks"].insert_one({"block_number": BLOCK_NUM})
        raise RuntimeError("Simulated error")
    except RuntimeError:
        pass

    print(
        "Without transaction -> blocks:",
        db["s_blocks"].count_documents({"block_number": BLOCK_NUM}),
    )
    db["s_blocks"].delete_one({"block_number": BLOCK_NUM})  # cleanup

    # 2. WITH transaction: insert block, fail before commit -> rolled back
    try:
        with client.start_session() as s, s.start_transaction():
            db["s_blocks"].insert_one({"block_number": BLOCK_NUM}, session=s)
            raise RuntimeError("Simulated error")
    except RuntimeError:
        pass

    print(
        "With transaction    -> blocks:",
        db["s_blocks"].count_documents({"block_number": BLOCK_NUM}),
    )
