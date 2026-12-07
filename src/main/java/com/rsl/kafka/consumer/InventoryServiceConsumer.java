package com.rsl.kafka.consumer;

import com.rsl.kafka.config.KafkaConfig;

public class InventoryServiceConsumer {

    public static void main(String[] args) {
        BaseOrderConsumer.run("Inventory Service", KafkaConfig.INVENTORY_GROUP_ID, (event, partition, offset) ->
                System.out.printf("[Inventory] partition=%d offset=%d | Updating stock at %s for %s | items=%s%n",
                        partition, offset, event.getRestaurantId(), event.getOrderId(), event.getItems())
        );
    }
}
