package com.gorkemuysal.ticket.service;

import com.gorkemuysal.ticket.Event;
import com.gorkemuysal.ticket.EventRepository;
import com.gorkemuysal.ticket.Ticket;
import com.gorkemuysal.ticket.TicketRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service("naive")
public class NaiveTicketService implements TicketService {

    private final EventRepository eventRepository;
    private final TicketRepository ticketRepository;

    NaiveTicketService(EventRepository eventRepository, TicketRepository ticketRepository) {
        this.eventRepository = eventRepository;
        this.ticketRepository = ticketRepository;
    }

    @Override
    @Transactional
    public void purchase(Long eventId) {
        Event event = eventRepository.findById(eventId)
                .orElseThrow(() -> new EventNotFoundException(eventId));

        if (event.getRemaining() <= 0) {
            throw new SoldOutException(eventId);
        }

        eventRepository.updateRemaining(eventId, event.getRemaining() - 1);
        ticketRepository.save(new Ticket(eventId));
    }
}
