from kafka import KafkaProducer
import avro.io
import avro.datafile
import io
import time
import os

KAFKA_SERVER = "kafka:29092"
KAFKA_TOPIC = "sales_avro_topic"

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
AVRO_FILE_PATH = os.path.join(BASE_DIR, "sales_chunk.avro")

def produce_avro_to_kafka(avro_file):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: v
    )

    # Read Avro records
    with open(avro_file, "rb") as f:
        reader = avro.datafile.DataFileReader(f, avro.io.DatumReader())
        schema = reader.datum_reader.writer_schema
        records = [record for record in reader]
        reader.close()

    print(f"📦 Loaded {len(records)} records")

    for record in records:
        bytes_writer = io.BytesIO()
        encoder = avro.io.BinaryEncoder(bytes_writer)
        writer = avro.io.DatumWriter(schema)
        writer.write(record, encoder)
        raw_bytes = bytes_writer.getvalue()

        print(f"📤 Sending record: {record}")
        producer.send(KAFKA_TOPIC, raw_bytes)
        time.sleep(0.05)

    producer.flush()
    producer.close()
    print("✅ Finished sending Avro data")


if __name__ == "__main__":
    produce_avro_to_kafka(AVRO_FILE_PATH)
