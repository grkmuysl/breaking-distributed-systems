package com.gorkemuysal.hotel.room;

public enum ReservationStatus {
    HELD,        // oda ayrıldı ama ödeme bekleniyor: semantic lock
    CONFIRMED,   // ödeme alındı, oda kesin dolu
    RELEASED,    // telafi edildi, oda geri verildi
    WAITING      // oda yok ama HELD olan var: sonucu bekliyor
}