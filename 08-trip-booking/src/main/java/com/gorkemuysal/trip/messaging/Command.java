package com.gorkemuysal.trip.messaging;

import java.util.UUID;

// Orkestratörden servise: "şu seyahat için şunu yap"
public record Command(String messageId, String tripId, Step step, Action action) {

    public enum Action { RESERVE, CANCEL }

    public static Command reserve(String tripId, Step step) {
        return new Command(UUID.randomUUID().toString(), tripId, step, Action.RESERVE);
    }

    public static Command cancel(String tripId, Step step) {
        return new Command(UUID.randomUUID().toString(), tripId, step, Action.CANCEL);
    }
}