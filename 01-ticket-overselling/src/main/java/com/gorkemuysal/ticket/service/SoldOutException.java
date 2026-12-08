package com.gorkemuysal.ticket.service;

public class SoldOutException extends RuntimeException{
    public SoldOutException(Long eventId) {
        super("Tickets sold out. Event ID: " + eventId);
    }

    public SoldOutException(String message) {
        super(message);
    }
}
