package com.gorkemuysal.outbox.service;

import com.gorkemuysal.outbox.User;
import com.gorkemuysal.outbox.UserRepository;
import com.gorkemuysal.outbox.outbox.OutboxEvent;
import com.gorkemuysal.outbox.outbox.OutboxEventRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service("outbox")
public class OutboxRegistrationService implements RegistrationService{

    private final UserRepository userRepository;
    private final OutboxEventRepository outboxEventRepository;

    OutboxRegistrationService(UserRepository userRepository,OutboxEventRepository outboxEventRepository){
        this.userRepository = userRepository;
        this.outboxEventRepository = outboxEventRepository;
    }

    @Override
    @Transactional
    public User register(String email) {
        User user = userRepository.save(new User(email));

        outboxEventRepository.save(new OutboxEvent(
                user.getId().toString(),
                "UserRegistered",
                user.getId() + "," + email));

        return user;
    }

}
