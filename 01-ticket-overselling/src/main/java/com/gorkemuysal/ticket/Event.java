package com.gorkemuysal.ticket;

import jakarta.persistence.*;

@Entity
@Table(name = "events")
public class Event {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id ;

    String name;

    @Column(nullable = false)
    int remaining;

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
