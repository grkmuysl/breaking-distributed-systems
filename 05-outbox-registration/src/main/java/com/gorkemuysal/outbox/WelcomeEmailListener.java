package com.gorkemuysal.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

// Sahte email-service: UserRegistered olayını dinleyip "e-posta gönderir"
@Component
public class WelcomeEmailListener {

    private static final Logger log = LoggerFactory.getLogger(WelcomeEmailListener.class);

    private final List<String> sentEmails = new CopyOnWriteArrayList<>();

    @KafkaListener(topics = KafkaTopics.USER_REGISTERED, groupId = "email-service")
    void onUserRegistered(String payload) {
        String email = payload.substring(payload.lastIndexOf(',') + 1);
        log.info("Sending welcome email to {}", email);
        sentEmails.add(email);
    }

    public List<String> sentEmails() {
        return sentEmails;
    }
}