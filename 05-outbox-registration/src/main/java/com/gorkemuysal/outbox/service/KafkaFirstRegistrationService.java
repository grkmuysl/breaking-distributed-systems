package com.gorkemuysal.outbox.service;

import com.gorkemuysal.outbox.CrashSimulator;
import com.gorkemuysal.outbox.KafkaTopics;
import com.gorkemuysal.outbox.User;
import com.gorkemuysal.outbox.UserRepository;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service("kafkaFirst")
public class KafkaFirstRegistrationService implements RegistrationService{

    private final UserRepository userRepository;
    private  final KafkaTemplate<String, String> kafkaTemplate;
    private final CrashSimulator crashSimulator;

    KafkaFirstRegistrationService(UserRepository userRepository , KafkaTemplate<String, String> kafkaTemplate ,CrashSimulator crashSimulator){
        this.userRepository = userRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.crashSimulator = crashSimulator;
    }

    @Override
    @Transactional
    public User register(String email) {
        // 1. Önce olay: Kafka'nın aldığından emin ol
        try {
            kafkaTemplate.send(KafkaTopics.USER_REGISTERED, email, email).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException("UserRegistered could not be sent", e);
        }

        // 2. Süreç tam burada ölürse...
        crashSimulator.beforeDbWrite();

        // 3. ...bu satır hiç çalışmaz
        return userRepository.save(new User(email));
    }


}
