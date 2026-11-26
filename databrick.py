
import json
from kafka import KafkaConsumer
from databricks import sql


# ==========================================
# 1. KAFKA CONFIGURATION
# ==========================================

BOOTSTRAP_SERVERS = "127.0.0.1:29092"
TOPIC_NAME = "processed_events"
GROUP_ID = "databricks-loader"

BATCH_SIZE = 10


# ==========================================
# 2. DATABRICKS CONFIGURATION
# ==========================================

DATABRICKS_CONFIG = {
    "server_hostname": "",
    "http_path": "",
    "access_token": ""
}

TARGET_TABLE = "data.streaming.kafka_events_silver"


# ==========================================
# 3. CONNECT TO KAFKA
# ==========================================

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    enable_auto_commit=False,
    auto_offset_reset="earliest"
)

print("Connected to Kafka")
print("Starting Kafka -> Databricks Loader...")


# ==========================================
# 4. CONNECT TO DATABRICKS
# ==========================================

db_connection = sql.connect(**DATABRICKS_CONFIG)
cursor = db_connection.cursor()

print("Connected to Azure Databricks")


# ==========================================
# 5. CREATE TARGET TABLE IF NOT EXISTS
# ==========================================

create_table_query = f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
    EVENT_ID STRING,
    CUSTOMER_ID STRING,
    EVENT_TYPE STRING,
    AMOUNT DECIMAL(10,2),
    CURRENCY STRING,
    EVENT_TIMESTAMP TIMESTAMP
)
"""

cursor.execute(create_table_query)

print(f"Target table ready: {TARGET_TABLE}")


# ==========================================
# 6. CHECK AND FIX TABLE SCHEMA
# ==========================================

cursor.execute(f"DESCRIBE TABLE {TARGET_TABLE}")

existing_columns = {
    row[0].lower()
    for row in cursor.fetchall()
    if row[0] and not row[0].startswith("#")
}

if "event_timestamp" not in existing_columns:

    print("EVENT_TIMESTAMP column is missing.")

    cursor.execute(f"""
        ALTER TABLE {TARGET_TABLE}
        ADD COLUMNS (EVENT_TIMESTAMP TIMESTAMP)
    """)

    print("EVENT_TIMESTAMP column added successfully.")

else:

    print("Table schema is already correct.")


# ==========================================
# 7. BATCH BUFFER
# ==========================================

buffer = []


# ==========================================
# 8. INSERT DATA INTO DATABRICKS
# ==========================================

def flush_to_databricks(records):

    insert_query = f"""
        INSERT INTO {TARGET_TABLE}
        (
            EVENT_ID,
            CUSTOMER_ID,
            EVENT_TYPE,
            AMOUNT,
            CURRENCY,
            event_ts
        )
        VALUES (
            ?, ?, ?,
            CAST(? AS DECIMAL(10,2)),
            ?,
            CAST(? AS TIMESTAMP)
        )
    """

    rows = [
        (
            record["event_id"],
            record["customer_id"],
            record["event_type"],
            str(record["amount"]) if record["amount"] is not None else None,
            record["currency"],
            record["event_timestamp"]
        )
        for record in records
    ]

    cursor.executemany(insert_query, rows)

    print(f"Inserted {len(rows)} rows into Databricks")


# ==========================================
# 9. CONSUME KAFKA MESSAGES
# ==========================================

try:

    for message in consumer:

        # Kafka value is received as bytes.
        event = json.loads(message.value.decode("utf-8"))

        buffer.append({
            "event_id": event["event_id"],
            "customer_id": event["customer_id"],
            "event_type": event["event_type"],
            "amount": event["amount"],
            "currency": event["currency"],
            "event_timestamp": event.get("event_timestamp")
        })

        print(f"Received event: {event['event_id']}")

        if len(buffer) >= BATCH_SIZE:

            try:

                # Insert batch into Databricks
                flush_to_databricks(buffer)

                # Commit Kafka offsets only after successful insert
                consumer.commit()

                buffer.clear()

                print("Kafka offsets committed successfully")

            except Exception as e:

                print(f"ERROR inserting batch into Databricks: {e}")

                # Do not commit failed batch offsets
                raise


except KeyboardInterrupt:

    print("Stopping consumer...")

    # Flush remaining records if manually stopped
    if buffer:

        try:
            flush_to_databricks(buffer)
            consumer.commit()
            buffer.clear()

            print("Remaining records inserted successfully.")

        except Exception as e:
            print(f"ERROR flushing remaining records: {e}")


except Exception as e:

    print(f"Consumer stopped because of an error: {e}")


finally:

    print("Closing connections...")

    cursor.close()
    db_connection.close()
    consumer.close()

    print("Kafka and Databricks connections closed.")
