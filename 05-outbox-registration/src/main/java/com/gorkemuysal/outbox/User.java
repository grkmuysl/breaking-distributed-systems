package com.gorkemuysal.outbox;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "users")
public class User {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private String email;

    Instant createdAt;

    protected User(){

    }

   public User(String email){
        this.email = email;
        this.createdAt = Instant.now();
    }

    public Long getId(){return id;}
}
