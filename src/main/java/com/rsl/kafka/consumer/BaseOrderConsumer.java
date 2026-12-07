package com.rsl.kafka.consumer;

import com.rsl.kafka.config.KafkaConfig;
import com.rsl.kafka.model.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;

public final class BaseOrderConsumer {

    @FunctionalInterface
    public interface OrderHandler {
        void handle(OrderEvent event, int partition, long offset);
    }

    private BaseOrderConsumer() {
    }

    public static void run(String serviceName, String groupId, OrderHandler handler) {
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(KafkaConfig.consumerProperties(groupId));
        CountDownLatch shutdownLatch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.printf("%n[%s] Stopping...%n", serviceName);
            consumer.wakeup();
            try {
                shutdownLatch.await();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            consumer.subscribe(List.of(KafkaConfig.ORDERS_TOPIC));
            System.out.printf("[%s] Listening on topic=%s group=%s%n",
                    serviceName, KafkaConfig.ORDERS_TOPIC, groupId);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        OrderEvent event = OrderEvent.fromJson(record.value());
                        handler.handle(event, record.partition(), record.offset());
                    } catch (Exception ex) {
                        System.err.printf("[%s] Failed to parse record partition=%d offset=%d: %s%n",
                                serviceName, record.partition(), record.offset(), ex.getMessage());
                    }

                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    consumer.commitSync(Collections.singletonMap(tp, new OffsetAndMetadata(record.offset() + 1)));
                }
            }
        } catch (WakeupException ignored) {
            // Normal shutdown
        } finally {
            consumer.close();
            System.out.printf("[%s] Closed.%n", serviceName);
            shutdownLatch.countDown();
        }
    }
}
