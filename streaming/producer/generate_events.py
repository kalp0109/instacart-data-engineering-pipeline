
import json
import random
import time

from itertools import count
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer

from streaming.config.kafka_config import (
    KAFKA_SERVER,
    ORDERS_TOPIC
)

fake = Faker()

# Generate unique order IDs for this producer run
ORDER_ID_SEQUENCE = count(
    start=int(datetime.now(timezone.utc).timestamp() * 1000)
)

# Store currently active orders in memory
active_orders = {}

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)


def generate_insert_event():

    order_number = random.randint(1, 100)

    order_data = {
        "order_id": next(ORDER_ID_SEQUENCE),
        "user_id": random.randint(1, 10000),
        "eval_set": "streaming",
        "order_number": order_number,
        "order_dow": random.randint(0, 6),
        "order_hour_of_day": random.randint(0, 23),
        "days_since_prior_order": (
            None if order_number == 1
            else float(random.randint(1, 30))
        )
    }

    order_data["event_version"] = 1

    active_orders[order_data["order_id"]] = order_data.copy()

    return create_event(order_data, "INSERT")


def generate_update_event():

    order_id = random.choice(list(active_orders.keys()))

    order_data = active_orders[order_id].copy()

    order_data["event_version"] += 1

    # Change order attributes
    order_data["order_hour_of_day"] = random.randint(0, 23)

    order_data["order_dow"] = random.randint(0, 6)

    active_orders[order_id] = order_data.copy()

    return create_event(order_data, "UPDATE")


def generate_delete_event():

    order_id = random.choice(list(active_orders.keys()))

    order_data = active_orders[order_id].copy()

    order_data["event_version"] += 1

    # Remove order from active state
    del active_orders[order_id]

    return create_event(order_data, "DELETE")


def create_event(order_data, operation):

    event = {
        **order_data,
        "event_id": fake.uuid4(),
        "operation": operation,
        "event_timestamp": datetime.now(timezone.utc).isoformat()
    }

    return event


def send_event(event):

    producer.send(
        ORDERS_TOPIC,
        value=event
    ).get(timeout=10)

    print(
        f"Event sent: {event['operation']} | "
        f"Order ID: {event['order_id']} | "
        f"Version: {event['event_version']}"
    )


if __name__ == "__main__":

    try:

        print("Starting Instamart CDC event generation...")

        # First generate 20 new orders
        for _ in range(20):

            event = generate_insert_event()
            send_event(event)

            time.sleep(0.5)

        # Then generate 30 mixed CDC events
        for _ in range(30):

            if not active_orders:
                operation = "INSERT"
            else:
                operation = random.choices(
                    ["INSERT", "UPDATE", "DELETE"],
                    weights=[60, 30, 10],
                    k=1
                )[0]

            if operation == "INSERT":
                event = generate_insert_event()

            elif operation == "UPDATE":
                event = generate_update_event()

            else:
                event = generate_delete_event()

            send_event(event)

            time.sleep(random.uniform(0.3, 1.5))

        producer.flush()

        print("CDC event generation completed!")

    finally:
        producer.close()
