package com.rsl.kafka.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public class OrderEvent {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

    @JsonProperty("customer_name")
    private String customerName;

    @JsonProperty("items")
    private List<String> items;

    @JsonProperty("order_time")
    private String orderTime;

    @JsonProperty("order_status")
    private String orderStatus;

    public OrderEvent() {
    }

    public OrderEvent(
            String orderId,
            String restaurantId,
            String customerName,
            List<String> items,
            String orderTime,
            String orderStatus) {
        this.orderId = orderId;
        this.restaurantId = restaurantId;
        this.customerName = customerName;
        this.items = items;
        this.orderTime = orderTime;
        this.orderStatus = orderStatus;
    }

    public static OrderEvent create(
            String orderId,
            String restaurantId,
            String customerName,
            List<String> items,
            String orderStatus) {
        String id = (orderId == null || orderId.isBlank())
                ? "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase()
                : orderId;
        String status = (orderStatus == null || orderStatus.isBlank()) ? "CREATED" : orderStatus;
        return new OrderEvent(id, restaurantId, customerName, items, Instant.now().toString(), status);
    }

    public String toJson() throws JsonProcessingException {
        return OBJECT_MAPPER.writeValueAsString(this);
    }

    public static OrderEvent fromJson(String json) throws JsonProcessingException {
        return OBJECT_MAPPER.readValue(json, OrderEvent.class);
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getRestaurantId() {
        return restaurantId;
    }

    public void setRestaurantId(String restaurantId) {
        this.restaurantId = restaurantId;
    }

    public String getCustomerName() {
        return customerName;
    }

    public void setCustomerName(String customerName) {
        this.customerName = customerName;
    }

    public List<String> getItems() {
        return items;
    }

    public void setItems(List<String> items) {
        this.items = items;
    }

    public String getOrderTime() {
        return orderTime;
    }

    public void setOrderTime(String orderTime) {
        this.orderTime = orderTime;
    }

    public String getOrderStatus() {
        return orderStatus;
    }

    public void setOrderStatus(String orderStatus) {
        this.orderStatus = orderStatus;
    }
}
