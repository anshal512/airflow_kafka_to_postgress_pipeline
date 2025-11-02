from kafka import KafkaConsumer
import avro.schema
import avro.io
import avro.datafile
import io
import psycopg2
import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sales_avro_topic")

DB_CONFIG = {
    "dbname": os.getenv("POSTGRES_DB"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
    "host": os.getenv("POSTGRES_HOST"),
    "port": os.getenv("POSTGRES_PORT"),
}

# AVRO FILE
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
AVRO_FILE_PATH = os.path.join(BASE_DIR, "sales_chunk.avro")

print(f"🔎 Loading schema from: {AVRO_FILE_PATH}")

# Load schema from avro file
with open(AVRO_FILE_PATH, "rb") as f:
    reader = avro.datafile.DataFileReader(f, avro.io.DatumReader())
    SCHEMA = reader.datum_reader.writer_schema
    reader.close()
print("✅ Schema loaded successfully")


# Connect to Postgres
conn = psycopg2.connect(**DB_CONFIG)
cursor = conn.cursor()

# Create table
cursor.execute("""
CREATE TABLE IF NOT EXISTS sales (
    order_id TEXT,
    product_id TEXT,
    quantity INT,
    price FLOAT,
    discount_rate FLOAT,
    order_date TEXT
);
""")
conn.commit()
print("✅ Table ready")


def decode_avro_message(message_bytes):
    try:
        bytes_reader = io.BytesIO(message_bytes)
        decoder = avro.io.BinaryDecoder(bytes_reader)
        reader = avro.io.DatumReader(SCHEMA)
        return reader.read(decoder)
    except Exception as e:
        print(f"⚠️ Decode error: {e}")
        return None


def insert_into_postgres(record):
    try:
        cursor.execute("""
            INSERT INTO sales (order_id, product_id, quantity, price, discount_rate, order_date)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            record.get("order_id"),
            record.get("product_id"),
            record.get("quantity"),
            record.get("price"),
            record.get("discount_rate"),
            record.get("order_date")
        ))
        conn.commit()
        print(f"✅ Inserted: {record}")
    except Exception as e:
        conn.rollback()
        print(f"❌ DB Insert Error: {e}")


def consume_messages():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_SERVER,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=15000
    )

    print("\n📥 Listening for messages...\n")
    for msg in consumer:
        record = decode_avro_message(msg.value)
        if record:
            insert_into_postgres(record)
        else:
            print("❌ Invalid message")

    consumer.close()
    print("✅ Consumer stopped")


if __name__ == "__main__":
    consume_messages()
