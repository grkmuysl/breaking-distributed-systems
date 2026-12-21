package com.gorkemuysal.hotel.room;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "room_inventory")
public class RoomInventory {

    @Id
    private String roomType;

    private int available;

    protected RoomInventory() {
    }

    public RoomInventory(String roomType, int available) {
        this.roomType = roomType;
        this.available = available;
    }

    public int getAvailable() { return available; }
}