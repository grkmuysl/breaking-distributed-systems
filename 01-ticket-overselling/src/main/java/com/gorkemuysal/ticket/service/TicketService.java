package com.gorkemuysal.ticket.service;

public interface TicketService {
    void purchase(Long eventId);

    default long retries() { return 0; }
    default void resetMetrics() {}
}
