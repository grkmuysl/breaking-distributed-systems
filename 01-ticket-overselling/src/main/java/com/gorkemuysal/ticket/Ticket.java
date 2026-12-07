package com.gorkemuysal.ticket;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "tickets")
public class Ticket {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private Long eventId;

    private Instant soldAt;

    protected Ticket() {
    }

    public Ticket(Long eventId){
        this.eventId = eventId;
        soldAt = Instant.now();
    }
}
