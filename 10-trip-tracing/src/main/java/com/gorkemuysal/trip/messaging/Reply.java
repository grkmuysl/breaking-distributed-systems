package com.gorkemuysal.trip.messaging;

import java.util.UUID;

// Servisten orkestratöre: "istediğin iş oldu / olmadı"
public record Reply(String messageId, String tripId, Step step, Command.Action action, boolean success) {

    public static Reply success(Command command) {
        return new Reply(UUID.randomUUID().toString(), command.tripId(), command.step(), command.action(), true);
    }

    public static Reply failure(Command command) {
        return new Reply(UUID.randomUUID().toString(), command.tripId(), command.step(), command.action(), false);
    }
}