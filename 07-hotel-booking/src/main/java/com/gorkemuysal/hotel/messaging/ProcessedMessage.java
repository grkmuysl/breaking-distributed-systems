package com.gorkemuysal.hotel.messaging;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "processed_messages")
public class ProcessedMessage {

    @Id
    private String id;              // "servis:eventId"

    private Instant processedAt;

    protected ProcessedMessage() {
    }
}