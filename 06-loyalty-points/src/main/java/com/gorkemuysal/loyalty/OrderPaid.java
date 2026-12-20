package com.gorkemuysal.loyalty;

// order-service'in yayınladığı olay. Kafka'da "eventId,orderId,userId" olarak taşınıyor.
public record OrderPaid(String eventId, String orderId, String userId) {

    public static OrderPaid parse(String payload) {
        String[] parts = payload.split(",");
        if (parts.length != 3) {
            throw new MalformedEventException("Expected 'eventId,orderId,userId' but got: " + payload);
        }
        return new OrderPaid(parts[0], parts[1], parts[2]);
    }

    public String toPayload() {
        return eventId + "," + orderId + "," + userId;
    }
}