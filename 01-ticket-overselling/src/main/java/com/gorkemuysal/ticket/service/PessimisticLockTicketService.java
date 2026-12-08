package com.gorkemuysal.ticket.service;

import com.gorkemuysal.ticket.Event;
import com.gorkemuysal.ticket.EventRepository;
import com.gorkemuysal.ticket.Ticket;
import com.gorkemuysal.ticket.TicketRepository;
import jakarta.transaction.Transactional;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service("pessimistic")
public class PessimisticLockTicketService implements TicketService {

    private final EventRepository eventRepository;
    private final TicketRepository ticketRepository;

    PessimisticLockTicketService(EventRepository eventRepository, TicketRepository ticketRepository) {
        this.eventRepository = eventRepository;
        this.ticketRepository = ticketRepository;
    }

    @Override
    @Transactional
    public void purchase(Long eventId) {

        Event event = eventRepository.findByIdForUpdate(eventId)
                .orElseThrow(() -> new EventNotFoundException(eventId));

        if(event.getRemaining() <= 0){
            throw  new SoldOutException(eventId);
        }

        event.decrementRemaining();
        ticketRepository.save(new Ticket(eventId));


    }
}
