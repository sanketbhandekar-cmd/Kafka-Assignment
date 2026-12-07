package com.rsl.kafka.consumer;

import com.rsl.kafka.config.KafkaConfig;

public class KitchenServiceConsumer {

    public static void main(String[] args) {
        BaseOrderConsumer.run("Kitchen Service", KafkaConfig.KITCHEN_GROUP_ID, (event, partition, offset) ->
                System.out.printf("[Kitchen] partition=%d offset=%d | Preparing %s for %s | customer=%s | items=%s%n",
                        partition, offset, event.getOrderId(), event.getRestaurantId(),
                        event.getCustomerName(), event.getItems())
        );
    }
}
