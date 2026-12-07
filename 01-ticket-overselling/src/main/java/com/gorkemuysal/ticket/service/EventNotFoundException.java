package com.gorkemuysal.ticket.service;

public class EventNotFoundException extends RuntimeException {
    public EventNotFoundException(Long eventId) {
        super("Event not found. Event ID: " + eventId);
    }
}
