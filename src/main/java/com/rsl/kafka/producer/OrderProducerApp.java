package com.rsl.kafka.producer;

import com.rsl.kafka.config.KafkaConfig;
import com.rsl.kafka.model.OrderEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class OrderProducerApp {

    public static void main(String[] args) {
        if (args.length == 0 || "--help".equals(args[0]) || "-h".equals(args[0])) {
            printUsage();
            return;
        }

        Map<String, String> options = parseArgs(args);
        String restaurantId = requireOption(options, "--restaurant-id").trim().toUpperCase();
        if (!KafkaConfig.VALID_RESTAURANTS.contains(restaurantId)) {
            System.err.println("Invalid --restaurant-id: " + restaurantId + ". Expected: " + KafkaConfig.VALID_RESTAURANTS);
            System.exit(1);
        }

        String customerName = requireOption(options, "--customer").trim();
        List<String> items = Arrays.stream(requireOption(options, "--items").split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
        if (items.isEmpty()) {
            System.err.println("--items cannot be empty");
            System.exit(1);
        }

        OrderEvent event = OrderEvent.create(
                options.get("--order-id"),
                restaurantId,
                customerName,
                items,
                options.get("--status")
        );

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(KafkaConfig.producerProperties())) {
            String payload = event.toJson();
            ProducerRecord<String, String> record = new ProducerRecord<>(
                    KafkaConfig.ORDERS_TOPIC,
                    event.getRestaurantId(),
                    payload
            );
            RecordMetadata metadata = producer.send(record).get();

            System.out.printf("Sent order %s | key=%s | partition=%d | offset=%d%n",
                    event.getOrderId(), event.getRestaurantId(), metadata.partition(), metadata.offset());
            System.out.println("Payload: " + payload);
        } catch (Exception ex) {
            System.err.println("Failed to send order: " + ex.getMessage());
            System.exit(1);
        }
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> options = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            if (!flag.startsWith("--") || i + 1 >= args.length || args[i + 1].startsWith("--")) {
                System.err.println("Invalid argument near: " + flag);
                printUsage();
                System.exit(1);
            }
            options.put(flag, args[++i]);
        }
        return options;
    }

    private static String requireOption(Map<String, String> options, String key) {
        String value = options.get(key);
        if (value == null || value.isBlank()) {
            System.err.println("Missing required option: " + key);
            printUsage();
            System.exit(1);
        }
        return value;
    }

    private static void printUsage() {
        System.out.println("Usage: OrderProducerApp --restaurant-id <id> --customer <name> --items <a,b> [--order-id <id>] [--status <status>]");
    }
}
