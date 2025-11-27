import json
import clickhouse_connect
from datetime import datetime

# ==========================
# ClickHouse Client
# ==========================
ch = clickhouse_connect.get_client(
    host="localhost",
    port=8123,
    username="admin",
    password="admin123"
)

# CDC target table
CDC_TABLE = "transactions_cdc"

# Create table (idempotent)
ch.command(f"""
CREATE TABLE IF NOT EXISTS {CDC_TABLE} (
    trx_id Int64,
    user_id Int64,
    amount Float64,
    last_event String,
    updated_at DateTime
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY trx_id
""")

# ==========================
# Function: Process Event
# ==========================
def process_event(event):
    trx_id = event.get("trx_id")
    ev_type = event.get("type")
    now = datetime.now()

    # INSERT event
    if ev_type == "insert":
        ch.insert(
            CDC_TABLE,
            [(trx_id, event["user_id"], event["amount"], "insert", now)],
            column_names=["trx_id", "user_id", "amount", "last_event", "updated_at"]
        )

    # UPDATE event
    elif ev_type == "update":
        # Upsert (ReplacingMergeTree will keep latest version)
        ch.insert(
            CDC_TABLE,
            [(trx_id, event.get("user_id", 0), event["amount"], "update", now)],
            column_names=["trx_id", "user_id", "amount", "last_event", "updated_at"]
        )

    # DELETE event
    elif ev_type == "delete":
        # Soft delete: amount = 0
        ch.insert(
            CDC_TABLE,
            [(trx_id, 0, 0.0, "delete", now)],
            column_names=["trx_id", "user_id", "amount", "last_event", "updated_at"]
        )


# ==========================
# MAIN LOOP — event consumer
# ==========================
def consume_events(file_path):
    with open(file_path, "r") as f:
        for line in f:
            try:
                event = json.loads(line)

                # deduplicate: read existing record
                existing = ch.query(
                    f"SELECT last_event FROM {CDC_TABLE} WHERE trx_id = %(id)s",
                    {'id': event["trx_id"]}
                )

                last = existing.result_rows[0][0] if existing.result_rows else None

                # simple dedup logic
                if last == event["type"]:
                    print(f"Duplicate event ignored: {event}")
                    continue

                # process
                process_event(event)

                print(f"Processed event: {event}")

            except Exception as e:
                print(f"⚠ ERROR processing event: {e}")
                # failure handler → log to a DLQ file
                with open("dlq.log", "a") as dlq:
                    dlq.write(line)


# Run
consume_events("events.jsonl")
