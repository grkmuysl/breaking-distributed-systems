package com.gorkemuysal.loyalty;

// Mesaj hiçbir zaman işlenemez: tekrar denemek anlamsız
public class MalformedEventException extends RuntimeException {
    public MalformedEventException(String message) {
        super(message);
    }
}