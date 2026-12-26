package com.gorkemuysal.food.payment;

import com.gorkemuysal.food.messaging.Inbox;
import com.gorkemuysal.food.messaging.Outbox;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository payments;
    private final BankClient bank;
    private final Inbox inbox;
    private final Outbox outbox;
    private final TransactionTemplate tx;
    private final Duration backoff;
    private final Duration giveUpAfter;

    PaymentService(PaymentRepository payments, BankClient bank, Inbox inbox, Outbox outbox, TransactionTemplate tx,
                   @Value("${payment.retry.backoff:5s}") Duration backoff,
                   @Value("${payment.pending.give-up-after:2m}") Duration giveUpAfter) {
        this.payments = payments;
        this.bank = bank;
        this.inbox = inbox;
        this.outbox = outbox;
        this.tx = tx;
        this.backoff = backoff;
        this.giveUpAfter = giveUpAfter;
    }

    // PendingPaymentJob çağırır: son tarihi geçmiş PENDING ödemeler
    Instant giveUpDeadline() {
        return Instant.now().minus(giveUpAfter);
    }

    // Son tarih doldu, sonuç hâlâ bilinmiyor: vazgeç.
    // Tek işlemde: PENDING → RELEASING (bankaya koşulsuz "blokeyi kaldır" denecek) + order'a PaymentFailed.
    void giveUp(Payment payment) {
        tx.executeWithoutResult(status -> {
            // Şartlı geçiş: bu arada bankadan cevap gelip ödeme AUTHORIZED/DECLINED olduysa vazgeçmiyoruz.
            if (payments.startRelease(payment.getOrderId(), PaymentStatus.PENDING, Instant.now()) == 0) {
                return;
            }
            outbox.add("payment.events", payment.getOrderId(), new PaymentFailed(payment.getOrderId()));
            log.warn("gave up on payment for order {} after {} attempts, releasing any hold",
                    payment.getOrderId(), payment.getAttempts());
        });
    }

    void authorize(String messageKey, AuthorizePayment command) {
        // 1) Kısa işlem: "bankaya soruyoruz" diye kaydet ve hemen bitir.
        //    Banka çağrısı sırasında çöksek bile yeniden açıldığımızda bu soruyu hatırlarız.
        boolean firstTime = Boolean.TRUE.equals(tx.execute(status -> {
            if (!inbox.firstTime(messageKey)) {
                return false;
            }
            // İlk yeniden deneme zamanı şimdiden yazılı: aşağıda cevap gelmezse ya da biz çökersek iş onu bulur.
            payments.save(new Payment(command.orderId(), command.customerId(), command.amountKurus(),
                    PaymentStatus.PENDING, Instant.now().plus(backoff)));
            return true;
        }));
        if (!firstTime) {
            log.info("duplicate {} ignored", messageKey);
            return;
        }

        // 2) İşlem DIŞINDA bankayı çağır: beklerken ne veritabanı bağlantısı ne kilit tutuyoruz.
        Optional<BankClient.Result> result =
                bank.authorize("authorize-" + command.orderId(), command.customerId(), command.amountKurus());

        // 3) Cevap geldiyse ikinci kısa işlemde sonucu yaz. Gelmediyse ödeme PENDING kalır.
        result.ifPresentOrElse(
                r -> tx.executeWithoutResult(status -> complete(command.orderId(), r)),
                () -> log.warn("payment for order {} stays PENDING", command.orderId()));
    }

    // PendingPaymentJob çağırır: aynı anahtarla bankaya yeniden sor.
    void retry(Payment payment) {
        Optional<BankClient.Result> result = bank.authorize(
                "authorize-" + payment.getOrderId(), payment.getCustomerId(), payment.getAmountKurus());

        result.ifPresentOrElse(
                r -> tx.executeWithoutResult(status -> complete(payment.getOrderId(), r)),
                () -> {
                    // Hâlâ bilinmiyor: her denemede bekleme süresi ikiye katlanır (5 sn, 10 sn, 20 sn, ...)
                    Duration wait = backoff.multipliedBy(1L << Math.min(payment.getAttempts() + 1, 6));
                    tx.executeWithoutResult(status -> payments.scheduleNextAttempt(
                            payment.getOrderId(), PaymentStatus.PENDING, Instant.now().plus(wait)));
                    log.warn("payment for order {} still unknown after attempt {}, next in {}",
                            payment.getOrderId(), payment.getAttempts() + 1, wait);
                });
    }

    private void complete(UUID orderId, BankClient.Result result) {
        PaymentStatus to = result == BankClient.Result.APPROVED ? PaymentStatus.AUTHORIZED : PaymentStatus.DECLINED;
        // Şartlı geçiş: sonucu başka biri zaten yazdıysa ikinci kez yazma, olayı da ikinci kez gönderme.
        if (payments.transition(orderId, PaymentStatus.PENDING, to) == 0) {
            return;
        }
        Payment payment = payments.findByOrderId(orderId).getFirst();
        if (to == PaymentStatus.AUTHORIZED) {
            outbox.add("payment.events", orderId, new PaymentAuthorized(orderId, payment.getId()));
        } else {
            outbox.add("payment.events", orderId, new PaymentDeclined(orderId));
        }
    }

    @Transactional
    void release(String messageKey, ReleasePayment command) {
        if (!inbox.firstTime(messageKey)) {
            log.info("duplicate {} ignored", messageKey);
            return;
        }
        // Burada bankayı çağırmıyoruz; sadece "kaldırılacak" diye işaretliyoruz. Bankayla PendingPaymentJob konuşur
        // ve banka onaylayana kadar tekrar dener.
        if (payments.startRelease(command.orderId(), PaymentStatus.AUTHORIZED, Instant.now()) == 0) {
            // Bloke yok ya da zaten kaldırılıyor: yapılacak bir şey yok. Hata değil (koşulsuz telafi).
            log.info("nothing to release for order {}", command.orderId());
        }
    }

    // PendingPaymentJob çağırır: bankaya "blokeyi kaldır" de, onaylanana kadar aralıklarla tekrarla.
    void retryRelease(Payment payment) {
        if (bank.release("authorize-" + payment.getOrderId())) {
            tx.executeWithoutResult(status ->
                    payments.transition(payment.getOrderId(), PaymentStatus.RELEASING, PaymentStatus.RELEASED));
            return;
        }
        Duration wait = backoff.multipliedBy(1L << Math.min(payment.getAttempts() + 1, 6));
        tx.executeWithoutResult(status -> payments.scheduleNextAttempt(
                payment.getOrderId(), PaymentStatus.RELEASING, Instant.now().plus(wait)));
        log.warn("release for order {} not confirmed after attempt {}, next in {}",
                payment.getOrderId(), payment.getAttempts() + 1, wait);
    }

    @Transactional
    void capture(String messageKey, CapturePayment command) {
        if (!inbox.firstTime(messageKey)) {
            log.info("duplicate {} ignored", messageKey);
            return;
        }
        // release gibi: kararı kaydet, bankayla PendingPaymentJob konuşsun.
        if (payments.startCapture(command.orderId(), PaymentStatus.AUTHORIZED, Instant.now()) == 0) {
            log.warn("payment for order {} is not AUTHORIZED, capture ignored", command.orderId());
        }
    }

    // PendingPaymentJob çağırır: tahsil et, onaylanana kadar aralıklarla tekrarla. Son tarih YOK:
    // restoran yemeği yapmaya başladı, blokeyi kaldırıp vazgeçmek doğru olmaz.
    void retryCapture(Payment payment) {
        if (bank.capture("authorize-" + payment.getOrderId(), payment.getAmountKurus())) {
            // Tahsilat bitti. Bu arada iade istendiyse iade de bu işlemde başlar.
            tx.executeWithoutResult(status -> payments.finishCapture(payment.getOrderId(), Instant.now()));
            return;
        }
        int attempt = payment.getAttempts() + 1;
        Duration wait = backoff.multipliedBy(1L << Math.min(attempt, 6));
        tx.executeWithoutResult(status -> payments.scheduleNextAttempt(
                payment.getOrderId(), PaymentStatus.CAPTURING, Instant.now().plus(wait)));
        if (attempt >= 10) {
            // Uzun süredir başarısız: bir insanın bakması gerek (alarm buraya bağlanır)
            log.error("capture for order {} still failing after {} attempts, needs attention",
                    payment.getOrderId(), attempt);
        } else {
            log.warn("capture for order {} not confirmed after attempt {}, next in {}",
                    payment.getOrderId(), attempt, wait);
        }
    }

    @Transactional
    void refund(String messageKey, RefundPayment command) {
        if (!inbox.firstTime(messageKey)) {
            log.info("duplicate {} ignored", messageKey);
            return;
        }
        UUID orderId = command.orderId();
        Instant now = Instant.now();
        // Paranın o anki durumuna göre karar veriyoruz. Her adım şartlı: yalnızca biri tutar.
        if (payments.startRelease(orderId, PaymentStatus.AUTHORIZED, now) == 1) {
            log.info("order {} not captured yet, releasing hold instead of refund", orderId);   // daha ucuz
        } else if (payments.requestRefund(orderId) == 1) {
            log.info("capture for order {} in flight, refund will start when it completes", orderId);
        } else if (payments.startRefund(orderId, PaymentStatus.CAPTURED, now) == 1) {
            log.info("refund started for order {}", orderId);
        } else {
            log.info("nothing to refund for order {}", orderId);
        }
    }

    // PendingPaymentJob çağırır: iade et, onaylanana kadar aralıklarla tekrarla.
    // Son tarih YOK: müşterinin parası geri dönmeden bu iş bitmez.
    void retryRefund(Payment payment) {
        if (bank.refund("authorize-" + payment.getOrderId(), payment.getAmountKurus())) {
            tx.executeWithoutResult(status ->
                    payments.transition(payment.getOrderId(), PaymentStatus.REFUNDING, PaymentStatus.REFUNDED));
            return;
        }
        int attempt = payment.getAttempts() + 1;
        Duration wait = backoff.multipliedBy(1L << Math.min(attempt, 6));
        tx.executeWithoutResult(status -> payments.scheduleNextAttempt(
                payment.getOrderId(), PaymentStatus.REFUNDING, Instant.now().plus(wait)));
        if (attempt >= 10) {
            log.error("refund for order {} still failing after {} attempts, needs attention",
                    payment.getOrderId(), attempt);
        } else {
            log.warn("refund for order {} not confirmed after attempt {}, next in {}",
                    payment.getOrderId(), attempt, wait);
        }
    }
}