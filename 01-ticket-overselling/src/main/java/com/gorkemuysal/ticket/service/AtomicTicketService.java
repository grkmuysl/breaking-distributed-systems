package com.gorkemuysal.ticket.service;

import com.gorkemuysal.ticket.EventRepository;
import com.gorkemuysal.ticket.Ticket;
import com.gorkemuysal.ticket.TicketRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service("atomic")
public class AtomicTicketService implements TicketService{

    private final EventRepository eventRepository;
    private final TicketRepository ticketRepository;

    AtomicTicketService(EventRepository eventRepository, TicketRepository ticketRepository) {
        this.eventRepository = eventRepository;
        this.ticketRepository = ticketRepository;
    }

    @Override
    @Transactional
    public void purchase(Long eventId) {

        if(eventRepository.decrementIfAvailable(eventId) == 0){
            if(eventRepository.existsById(eventId)){
                throw new SoldOutException(eventId);
            }

            throw new EventNotFoundException(eventId);

        }else {
            ticketRepository.save(new Ticket(eventId));
        }

    }
}
