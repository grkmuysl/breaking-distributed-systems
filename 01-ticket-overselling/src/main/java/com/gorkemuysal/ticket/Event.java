package com.gorkemuysal.ticket;

import jakarta.persistence.*;

@Entity
@Table(name = "events")
public class Event {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String name;

    @Column(nullable = false)
    private int remaining;

    @Version
    private Long version;

    protected Event(){

    }

    Event(String name, int remaining){
        this.name = name;
        this.remaining = remaining;
    }

    public Long getId(){
        return id;
    }

    public String getName(){
        return name;
    }

    public int getRemaining(){
        return remaining;
    }

    public void decrementRemaining() {
        this.remaining--;
    }

}
