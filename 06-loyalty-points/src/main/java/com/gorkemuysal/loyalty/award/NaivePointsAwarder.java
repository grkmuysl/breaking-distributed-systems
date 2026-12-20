package com.gorkemuysal.loyalty.award;

import com.gorkemuysal.loyalty.LoyaltyAccountRepository;
import com.gorkemuysal.loyalty.OrderPaid;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

// Naif: her mesajda puanı artır
@Service("naive")
public class NaivePointsAwarder implements PointsAwarder {

    private final LoyaltyAccountRepository accountRepository;

    public NaivePointsAwarder(LoyaltyAccountRepository accountRepository) {
        this.accountRepository = accountRepository;
    }

    @Override
    @Transactional
    public void award(OrderPaid event) {
        accountRepository.addPoints(event.userId(), POINTS_PER_ORDER);
    }
}