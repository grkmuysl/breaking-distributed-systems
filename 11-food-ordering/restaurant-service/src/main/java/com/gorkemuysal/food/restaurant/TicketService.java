package com.gorkemuysal.food.restaurant;

import com.gorkemuysal.food.messaging.Outbox;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
class TicketService {

    enum Outcome {
        DECIDED,           // karar bu istekle verildi, order'a olay gidiyor
        ALREADY_DECIDED,   // aynı karar daha önce verilmiş: tekrar gelen istek, zararsız
        CONFLICT,          // farklı bir karar daha önce verilmiş: geri dönülemez
        NOT_FOUND
    }

    private final TicketRepository tickets;
    private final Outbox outbox;

    TicketService(TicketRepository tickets, Outbox outbox) {
        this.tickets = tickets;
        this.outbox = outbox;
    }

    @Transactional
    Outcome decide(UUID orderId, TicketStatus decision) {
        // Şartlı geçiş: yalnızca WAITING bir fiş karar alabilir. Aynı anda gelen iki istekten
        // ilki satırı kilitleyip değiştirir; ikincisi bekler, sonra koşulu yeniden dener ve 0 satır görür.
        if (tickets.transition(orderId, TicketStatus.WAITING, decision) == 1) {
            Object event = decision == TicketStatus.ACCEPTED
                    ? new RestaurantAccepted(orderId)
                    : new RestaurantRejected(orderId);
            outbox.add("restaurant.events", orderId, event);   // durum ve olay aynı işlemde
            return Outcome.DECIDED;
        }
        return tickets.findOneByOrderId(orderId)
                .map(ticket -> ticket.getStatus() == decision ? Outcome.ALREADY_DECIDED : Outcome.CONFLICT)
                .orElse(Outcome.NOT_FOUND);
    }
}