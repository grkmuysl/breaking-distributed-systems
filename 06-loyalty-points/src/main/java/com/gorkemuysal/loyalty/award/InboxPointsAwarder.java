package com.gorkemuysal.loyalty.award;

import com.gorkemuysal.loyalty.LoyaltyAccountRepository;
import com.gorkemuysal.loyalty.OrderPaid;
import com.gorkemuysal.loyalty.inbox.ProcessedMessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

// Inbox: mesaj ID'si ve puan güncellemesi aynı transaction'da
@Service("inbox")
public class InboxPointsAwarder implements PointsAwarder {

    private static final Logger log = LoggerFactory.getLogger(InboxPointsAwarder.class);

    private final ProcessedMessageRepository processedMessages;
    private final LoyaltyAccountRepository accountRepository;

    public InboxPointsAwarder(ProcessedMessageRepository processedMessages,
                              LoyaltyAccountRepository accountRepository) {
        this.processedMessages = processedMessages;
        this.accountRepository = accountRepository;
    }

    @Override
    @Transactional
    public void award(OrderPaid event) {
        if (processedMessages.markProcessed(event.eventId()) == 0) {
            log.info("Duplicate {} skipped", event.eventId());
            return;
        }
        accountRepository.addPoints(event.userId(), POINTS_PER_ORDER);
    }
}