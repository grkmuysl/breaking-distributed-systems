package com.gorkemuysal.food.messaging;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "inbox")
public class ProcessedMessage {

    @Id
    private String messageKey;   // örn. "AuthorizePayment:42" — birincil anahtar, yani benzersiz

    private Instant processedAt;

    protected ProcessedMessage() {
    }

    public ProcessedMessage(String messageKey) {
        this.messageKey = messageKey;
        this.processedAt = Instant.now();
    }

    public String getMessageKey() { return messageKey; }
    public Instant getProcessedAt() { return processedAt; }
}