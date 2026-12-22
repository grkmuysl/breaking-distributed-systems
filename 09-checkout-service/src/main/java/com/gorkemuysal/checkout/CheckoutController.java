package com.gorkemuysal.checkout;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.ResourceAccessException;

@RestController
public class CheckoutController {

    public record CheckoutRequest(String orderId, int amount) { }

    private final PspClient psp;
    private final CircuitBreaker breaker;
    private final Bulkhead bulkhead;
    private final PaymentRepository payments;

    public CheckoutController(PspClient psp, CircuitBreaker breaker, Bulkhead bulkhead,
                              PaymentRepository payments) {
        this.psp = psp;
        this.breaker = breaker;
        this.bulkhead = bulkhead;
        this.payments = payments;
    }

    @PostMapping("/checkout")
    ResponseEntity<String> checkout(@RequestBody CheckoutRequest request) {
        Payment payment = payments.save(new Payment(request.orderId(), request.amount()));   // PSP'yi aramadan ÖNCE kaydet
        try {
            String result = bulkhead.executeSupplier(() ->                 // önce: boş yer var mı?
                    breaker.executeSupplier(() ->                               // sonra: devre kapalı mı?
                            psp.charge(request.orderId(), request.amount())));
            save(payment, PaymentStatus.PAID);
            return json(HttpStatus.OK, result);
        } catch (CallNotPermittedException | BulkheadFullException rejected) {
            // Devre açık ya da PSP için ayrılan yer dolu: PSP'yi hiç aramadık, para kesinlikle çekilmedi
            save(payment, PaymentStatus.NOT_CHARGED);
            return json(HttpStatus.SERVICE_UNAVAILABLE, "{\"status\":\"NOT_CHARGED\",\"retryAfterSeconds\":10}");
        } catch (ResourceAccessException timeout) {
            // PSP cevap vermedi: ödeme alınmış da olabilir, alınmamış da. Mutabakat job'ı sonra soracak
            save(payment, PaymentStatus.UNKNOWN);
            return json(HttpStatus.GATEWAY_TIMEOUT, "{\"status\":\"UNKNOWN\"}");
        }
    }

    // PSP ile hiç ilgisi olmayan, anında cevap veren bir endpoint
    @GetMapping("/ping")
    String ping() {
        return "pong";
    }

    private void save(Payment payment, PaymentStatus status) {
        payment.markAs(status);
        payments.save(payment);
    }

    private static ResponseEntity<String> json(HttpStatus status, String body) {
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).body(body);
    }
}