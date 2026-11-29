# Food Delivery Backend

A hands-on Python and Apache Kafka project that demonstrates event-driven communication for a food-delivery system. The producer publishes order and payment events, while one or more consumers process events by topic.

## Features

- Publishes order events to the `orders` topic.
- Publishes payment events to the `payments` topic.
- Assigns a unique `event_id` to every message.
- Uses Kafka consumer groups and the earliest-offset reset policy.
- Starts a single-node Kafka broker with Docker Compose.
- Demonstrates separate processing paths for order and payment events.

## Technology Stack

- **Language:** Python
- **Messaging:** Apache Kafka
- **Kafka client:** `confluent-kafka`
- **Container runtime:** Docker with Docker Compose

## Workflow

```mermaid
flowchart LR
    A[producer.py] -->|JSON order event| B[Kafka: orders topic]
    A -->|JSON payment event| C[Kafka: payments topic]

    B --> D[Consumer Group: orders-group]
    C --> E[Consumer Group: payments-group]

    D --> F[Process Order Event]
    E --> G[Process Payment Event]

    subgraph Docker Compose
        B
        C
        H[Kafka Broker<br/>localhost:9092]
        B -.-> H
        C -.-> H
    end
```

### Event flow

1. `producer.py` connects to Kafka at `localhost:9092`.
2. It creates an order with ID `O101` and a payment with ID `P101`.
3. `publish_message()` adds a UUID `event_id`, serializes the payload as JSON, and publishes it to the requested topic.
4. `producer.flush()` waits until pending messages are sent.
5. `consumer.py` subscribes to one or more topics and reads messages from the earliest available offset.
6. The consumer prints the event and handles `orders` and `payments` events through separate branches.

## Repository Structure

```text
.
├── producer.py          # Creates and publishes order/payment events
├── consumer.py          # Consumes and processes subscribed Kafka topics
├── docker-compose.yaml  # Runs a single-node Kafka broker
├── README.md            # Project documentation
├── LICENSE              # MIT License
└── .gitignore           # Git ignored files and directories
```

## Prerequisites

- Python 3
- Docker and Docker Compose
- `confluent-kafka` Python package

Install the Python dependency:

```bash
pip install confluent-kafka
```

## Getting Started

### 1. Start Kafka

From the repository root, run:

```bash
docker compose up -d
```

Kafka will listen on `localhost:9092`. Docker Compose also creates a persistent `kafka_data` volume.

Verify that the broker is running:

```bash
docker compose ps
```

### 2. Start a consumer

Use a consumer group and one or more topic names:

```bash
python consumer.py order-consumer orders
```

To consume both event types in separate terminals:

```bash
python consumer.py order-consumer orders
python consumer.py payment-consumer payments
```

For both topics in one consumer:

```bash
python consumer.py food-delivery-consumer orders payments
```

Stop the consumer with `Ctrl+C`.

### 3. Publish events

In another terminal:

```bash
python producer.py
```

The script publishes one order event and one payment event, then prints Kafka delivery details.

## Example Events

### Order event

```json
{
  "order_id": "O101",
  "user": "koushik",
  "item": "chicken biriyani",
  "quantity": 10,
  "event_id": "<generated-uuid>"
}
```

### Payment event

```json
{
  "payment_id": "P101",
  "order_id": "O101",
  "amount": 350,
  "status": "SUCCESS",
  "event_id": "<generated-uuid>"
}
```

## Run Order

```bash
docker compose up -d
python consumer.py food-delivery-consumer orders payments
python producer.py
```

To stop Kafka and remove the containers:

```bash
docker compose down
```

To remove the broker's persistent data as well:

```bash
docker compose down -v
```

## Author

**Koushik Reddy**

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE).
