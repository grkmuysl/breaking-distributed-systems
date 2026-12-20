package com.gorkemuysal.loyalty.award;

import com.gorkemuysal.loyalty.OrderPaid;
import com.gorkemuysal.loyalty.ledger.PointsLedgerRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

// Doğal idempotency: ayrı inbox yok, işlemin kendisi UNIQUE(order_id) ile tekrar edilemez
@Service("ledger")
public class LedgerPointsAwarder implements PointsAwarder {

    private static final Logger log = LoggerFactory.getLogger(LedgerPointsAwarder.class);

    private final PointsLedgerRepository ledger;

    public LedgerPointsAwarder(PointsLedgerRepository ledger) {
        this.ledger = ledger;
    }

    @Override
    @Transactional
    public void award(OrderPaid event) {
        if (ledger.addEntry(event.orderId(), event.userId(), POINTS_PER_ORDER) == 0) {
            log.info("Order {} already awarded, skipped", event.orderId());
        }
    }
}