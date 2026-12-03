import json
import boto3

from datetime import datetime, timezone
from kafka import KafkaConsumer

from streaming.config.kafka_config import (
    KAFKA_SERVER,
    ORDERS_TOPIC
)

# AWS S3 configuration
S3_BUCKET = "instacart-kalpana"
S3_PREFIX = "raw/streaming/orders/"

# Initialize S3 client
s3 = boto3.client("s3")

# Initialize Kafka Consumer
consumer = KafkaConsumer(
    ORDERS_TOPIC,
    bootstrap_servers=KAFKA_SERVER,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    group_id="instamart-s3-consumer-v1",
    auto_offset_reset="earliest",
    enable_auto_commit=False
)


def upload_to_s3(event):

    # Extract event details
    event_id = event["event_id"]
    operation = event["operation"]

    # Partition events by event date
    event_date = event["event_timestamp"][:10]

    # Create unique S3 object key
    s3_key = (
        f"{S3_PREFIX}"
        f"event_date={event_date}/"
        f"{event_id}.json"
    )

    # Upload JSON event to S3
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=json.dumps(event).encode("utf-8"),
        ContentType="application/json"
    )

    print(
        f"Uploaded to S3 | "
        f"Operation: {operation} | "
        f"Order ID: {event['order_id']} | "
        f"Key: {s3_key}"
    )


if __name__ == "__main__":

    print("Instamart Kafka Consumer started...")

    try:

        for message in consumer:

            event = message.value

            try:

                # Upload event to S3
                upload_to_s3(event)

                # Commit Kafka offset only after successful S3 upload
                consumer.commit()

            except Exception as e:
                print(f"S3 upload failed: {e}")
                raise

    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")

    finally:
        consumer.close()
        print("Kafka Consumer closed.")
