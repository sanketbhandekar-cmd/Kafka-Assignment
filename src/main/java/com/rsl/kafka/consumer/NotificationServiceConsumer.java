package com.rsl.kafka.consumer;

import com.rsl.kafka.config.KafkaConfig;

public class NotificationServiceConsumer {

    public static void main(String[] args) {
        BaseOrderConsumer.run("Customer Notification Service", KafkaConfig.NOTIFICATION_GROUP_ID, (event, partition, offset) ->
                System.out.printf("[Notification] partition=%d offset=%d | Notifying %s: %s at %s is %s%n",
                        partition, offset, event.getCustomerName(), event.getOrderId(),
                        event.getRestaurantId(), event.getOrderStatus())
        );
    }
}
