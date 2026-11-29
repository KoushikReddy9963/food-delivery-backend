
import json
import uuid

from confluent_kafka import Producer


producer_config = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(producer_config)


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered to {msg.topic()} | "
            f"Partition: {msg.partition()} | "
            f"Offset: {msg.offset()}"
        )


def publish_message(topic, message):

    message["event_id"] = str(uuid.uuid4())

    value = json.dumps(message).encode("utf-8")

    producer.produce(
        topic=topic,
        value=value,
        callback=delivery_report
    )

    producer.flush()


order = {
    "order_id": "O101",
    "user": "koushik",
    "item": "chicken biriyani",
    "quantity": 10
}

publish_message("orders", order)


payment = {
    "payment_id": "P101",
    "order_id": "O101",
    "amount": 350,
    "status": "SUCCESS"
}

publish_message("payments", payment)
