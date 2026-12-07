package com.gorkemuysal.ticket;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "tickets")
public class Ticket {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;

    @Column(nullable = false)
    Long eventId;

    Instant soldAt;

    Ticket(Long eventId){
        this.eventId = eventId;
        soldAt = Instant.now();
    }
}
