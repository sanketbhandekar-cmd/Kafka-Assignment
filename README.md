# Restaurant Order Event Processing System

CLI-based Kafka application for processing restaurant orders (`RESTAURANT-101` and `RESTAURANT-102`) on topic `restaurant.orders.created` using `restaurant_id` as the message key.

## Project Setup

- `docker-compose.yml` - Single-node Kafka broker (KRaft mode)
- `OrderProducerApp` - CLI producer publishing JSON order events
- `KitchenServiceConsumer` - Consumer group `kitchen-svc.orders.order-created-processor`
- `InventoryServiceConsumer` - Consumer group `inventory-svc.orders.order-created-processor`
- `NotificationServiceConsumer` - Consumer group `notification-svc.orders.order-created-processor`

## 1. Start Kafka

```bash
docker compose up -d
docker compose ps
```

## 2. Create Topic

Create `restaurant.orders.created` with 3 partitions:

```bash
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic restaurant.orders.created \
  --partitions 3 \
  --replication-factor 1
```

Verify topic partitions:

```bash
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic restaurant.orders.created
```

## 3. Build Project

```bash
mvn clean package
```

## 4. Run Consumers

Start each consumer in a separate terminal:

```bash
# Terminal 1 - Kitchen Service
java -cp target/restaurant-order-kafka.jar com.rsl.kafka.consumer.KitchenServiceConsumer

# Terminal 2 - Inventory Service
java -cp target/restaurant-order-kafka.jar com.rsl.kafka.consumer.InventoryServiceConsumer

# Terminal 3 - Customer Notification Service
java -cp target/restaurant-order-kafka.jar com.rsl.kafka.consumer.NotificationServiceConsumer
```

## 5. Run Producer

Publish orders from another terminal:

```bash
java -cp target/restaurant-order-kafka.jar com.rsl.kafka.producer.OrderProducerApp \
  --restaurant-id RESTAURANT-101 \
  --customer "Naruto Uzumaki" \
  --items "Ichiraku Ramen,Gyoza"

java -cp target/restaurant-order-kafka.jar com.rsl.kafka.producer.OrderProducerApp \
  --restaurant-id RESTAURANT-102 \
  --customer "Monkey D. Luffy" \
  --items "Meat on the Bone,Cola"
```

Optional flags: `--order-id <id>`, `--status <status>` (default `CREATED`).

## 6. Failure Isolation and Recovery

1. Stop one consumer (for example, press `Ctrl+C` in the Inventory Service terminal) while keeping the others running.
2. Produce a few more orders using `OrderProducerApp`. Kitchen and Notification services continue processing them.
3. Restart Inventory Service:

```bash
java -cp target/restaurant-order-kafka.jar com.rsl.kafka.consumer.InventoryServiceConsumer
```

It resumes from its last committed offset and processes only the missed orders.

## 7. Replay Events

1. Stop the consumer group you want to replay (e.g. `Ctrl+C` in Inventory Service).
2. Reset offsets to the beginning using Kafka CLI:

```bash
docker exec kafka-broker /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group inventory-svc.orders.order-created-processor \
  --topic restaurant.orders.created \
  --reset-offsets \
  --to-earliest \
  --execute
```

3. Restart Inventory Service to reprocess all historical events from offset `0`.

## Stop Kafka

```bash
docker compose down
```
