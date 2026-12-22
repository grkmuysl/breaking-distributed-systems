package com.gorkemuysal.checkout;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

// Garsonu sonradan tekrar çağıran sistem: cevabı bilinmeyen ödemeleri PSP'ye sorar
@Component
public class ReconciliationJob {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationJob.class);

    private final PaymentRepository payments;
    private final PspClient psp;

    public ReconciliationJob(PaymentRepository payments, PspClient psp) {
        this.payments = payments;
        this.psp = psp;
    }

    @Scheduled(fixedDelayString = "${reconciliation.interval-ms:10000}")
    public void reconcile() {
        for (Payment payment : payments.findByStatus(PaymentStatus.UNKNOWN)) {
            try {
                PaymentStatus truth = psp.wasCharged(payment.getOrderId()) ? PaymentStatus.PAID : PaymentStatus.NOT_CHARGED;
                payment.markAs(truth);
                payments.save(payment);
                log.info("Reconciled {}: UNKNOWN → {}", payment.getOrderId(), truth);
            } catch (Exception stillDown) {
                // PSP hâlâ cevap vermiyor: UNKNOWN kalsın, bir sonraki turda tekrar sorarız
                log.warn("Could not reconcile {} yet", payment.getOrderId());
            }
        }
    }
}