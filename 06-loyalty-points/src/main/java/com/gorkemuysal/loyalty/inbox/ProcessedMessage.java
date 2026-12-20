package com.gorkemuysal.loyalty.inbox;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

// Inbox: işlenmiş her mesajın ID'si. PRIMARY KEY aynı ID'nin ikinci kez girmesini engeller.
@Entity
@Table(name = "processed_messages")
public class ProcessedMessage {

    @Id
    private String messageId;

    private Instant processedAt;

    protected ProcessedMessage() {
    }

    public String getMessageId() { return messageId; }
    public Instant getProcessedAt() { return processedAt; }
}