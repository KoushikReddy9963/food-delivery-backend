
import json
import sys

from confluent_kafka import Consumer


def start_consumer(group_id, topics):

    consumer_config = {
        "bootstrap.servers": "localhost:9092",
        "group.id": group_id,
        "auto.offset.reset": "earliest"
    }

    consumer = Consumer(consumer_config)

    consumer.subscribe(topics)

    print(f"{group_id} is running...")
    print(f"Subscribed topics: {topics}")

    try:
        while True:

            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print("Error:", msg.error())
                continue

            data = json.loads(
                msg.value().decode("utf-8")
            )

            topic = msg.topic()

            print(f"\nConsumer Group: {group_id}")
            print(f"Topic: {topic}")
            print(f"Received Message: {data}")

            if topic == "orders":
                print("Processing Order Event")

            elif topic == "payments":
                print("Processing Payment Event")

            print("--------------------------")

    except KeyboardInterrupt:
        print(f"\nStopping {group_id}")

    finally:
        consumer.close()


if __name__ == "__main__":

    group_id = sys.argv[1]
    topics = sys.argv[2:]

    start_consumer(group_id, topics)
