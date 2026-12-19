package com.gorkemuysal.outbox.service;

import com.gorkemuysal.outbox.KafkaTopics;
import com.gorkemuysal.outbox.User;
import com.gorkemuysal.outbox.UserRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service("dbFirst")
public class DbFirstRegistrationService implements RegistrationService{

    private final UserRepository userRepository;
    private  final KafkaTemplate<String, String> kafkaTemplate;
    private static final Logger log = LoggerFactory.getLogger(DbFirstRegistrationService.class);

    DbFirstRegistrationService(UserRepository userRepository , KafkaTemplate<String, String> kafkaTemplate){
        this.userRepository = userRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Transactional
    @Override
    public User register(String email) {

        User user = userRepository.save(new User(email));

        kafkaTemplate.send(KafkaTopics.USER_REGISTERED, user.getId().toString(), user.getId() + "," + email)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("UserRegistered could not be sent for {}", email, ex);
                    }
                });

        return user;
    }

}
