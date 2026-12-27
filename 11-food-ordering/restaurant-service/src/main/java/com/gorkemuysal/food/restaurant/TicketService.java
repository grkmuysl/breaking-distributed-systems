package com.gorkemuysal.food.restaurant;

import com.gorkemuysal.food.messaging.Outbox;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

@Service
class TicketService {

    enum Outcome {
        DECIDED,           // karar bu istekle verildi, order'a olay gidiyor
        ALREADY_DECIDED,   // aynı karar daha önce verilmiş: tekrar gelen istek, zararsız
        CONFLICT,          // farklı bir karar daha önce verilmiş: geri dönülemez
        NOT_FOUND
    }

    private static final Logger log = LoggerFactory.getLogger(TicketService.class);

    private final TicketRepository tickets;
    private final MenuItemRepository menu;
    private final Outbox outbox;
    private final Duration priceGrace;

    TicketService(TicketRepository tickets, MenuItemRepository menu, Outbox outbox,
                  @Value("${restaurant.price-grace:5m}") Duration priceGrace) {
        this.tickets = tickets;
        this.menu = menu;
        this.outbox = outbox;
        this.priceGrace = priceGrace;
    }

    // Fişi aç. Satırlardan biri menümüzde yoksa ya da fiyatı kabul edilemezse fiş hemen reddedilir:
    // mutfağın önüne yanlış fiyatlı bir sipariş düşmez, order da parayı serbest bırakır.
    // Çağıran işlemin içinde çalışır: fiş, ret ve olay birlikte yazılır.
    void open(RequestRestaurantApproval command) {
        tickets.save(new Ticket(command.orderId(), command.restaurantId(), command.lines()));

        Instant now = Instant.now();
        boolean pricesOk = command.lines().stream().allMatch(line -> menu.findById(line.itemId())
                .filter(item -> item.getRestaurantId().equals(command.restaurantId()))
                .map(item -> item.honors(line.unitPriceKurus(), now, priceGrace))
                .orElse(false));

        if (pricesOk) {
            log.info("ticket opened for order {} at {}", command.orderId(), command.restaurantId());
        } else {
            log.warn("order {} has an unknown item or a price we no longer honor, rejecting", command.orderId());
            decide(command.orderId(), TicketStatus.REJECTED);
        }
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