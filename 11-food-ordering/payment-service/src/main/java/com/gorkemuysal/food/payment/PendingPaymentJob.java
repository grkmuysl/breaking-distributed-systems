package com.gorkemuysal.food.payment;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;

// Bankayla yarım kalmış işleri belli aralıklarla bulur ve tamamlatır:
// cevabı bilinmeyen ödemeler (PENDING) ve onaylanmamış bloke kaldırmalar (RELEASING).
@Component
class PendingPaymentJob {

    private final PaymentRepository payments;
    private final PaymentService paymentService;

    PendingPaymentJob(PaymentRepository payments, PaymentService paymentService) {
        this.payments = payments;
        this.paymentService = paymentService;
    }

    @Scheduled(fixedDelayString = "${payment.retry.delay-ms:1000}")
    void run() {
        // Önce vazgeçilecekler: son tarihi geçmiş bir ödemeyi bankaya bir daha sormuyoruz
        for (Payment payment : payments.findTop50ByStatusAndCreatedAtBeforeOrderByCreatedAtAsc(
                PaymentStatus.PENDING, paymentService.giveUpDeadline())) {
            paymentService.giveUp(payment);
        }
        for (Payment payment : payments.findTop50ByStatusAndNextAttemptAtBeforeOrderByNextAttemptAtAsc(
                PaymentStatus.PENDING, Instant.now())) {
            paymentService.retry(payment);
        }
        for (Payment payment : payments.findTop50ByStatusAndNextAttemptAtBeforeOrderByNextAttemptAtAsc(
                PaymentStatus.RELEASING, Instant.now())) {
            paymentService.retryRelease(payment);
        }

        for (Payment payment : payments.findTop50ByStatusAndNextAttemptAtBeforeOrderByNextAttemptAtAsc(
                PaymentStatus.CAPTURING, Instant.now())) {
            paymentService.retryCapture(payment);
        }

        for (Payment payment : payments.findTop50ByStatusAndNextAttemptAtBeforeOrderByNextAttemptAtAsc(
                PaymentStatus.REFUNDING, Instant.now())) {
            paymentService.retryRefund(payment);
        }
    }
}