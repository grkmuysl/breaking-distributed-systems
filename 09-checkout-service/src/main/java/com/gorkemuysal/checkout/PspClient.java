package com.gorkemuysal.checkout;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

// Dışarıdaki ödeme sağlayıcısını (PSP) çağıran istemci
@Component
public class PspClient {

    private static final Logger log = LoggerFactory.getLogger(PspClient.class);

    private final RestClient http;
    private final int maxAttempts;
    private final boolean sendIdempotencyKey;
    private final String backoff;
    private final long backoffMs;

    public PspClient(@Value("${psp.url}") String pspUrl,
                     @Value("${psp.timeout-ms:2000}") long timeoutMs,            // 0 = timeout yok
                     @Value("${psp.max-attempts:1}") int maxAttempts,            // 1 = retry yok
                     @Value("${psp.idempotency-key:true}") boolean sendIdempotencyKey,
                     @Value("${psp.backoff:none}") String backoff,               // none | fixed | exponential-jitter
                     @Value("${psp.backoff-ms:200}") long backoffMs) {
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory();
        if (timeoutMs > 0) {
            factory.setReadTimeout(Duration.ofMillis(timeoutMs));
        }
        this.http = RestClient.builder().baseUrl(pspUrl).requestFactory(factory).build();
        this.maxAttempts = maxAttempts;
        this.sendIdempotencyKey = sendIdempotencyKey;
        this.backoff = backoff;
        this.backoffMs = backoffMs;
    }

    public String charge(String orderId, int amount) {
        String idempotencyKey = "charge-" + orderId;   // bir kez belirlenir, her denemede aynı
        for (int attempt = 1; ; attempt++) {
            try {
                return send(orderId, amount, idempotencyKey);
            } catch (ResourceAccessException | HttpServerErrorException failure) {
                log.warn("PSP attempt {}/{} for {} failed", attempt, maxAttempts, orderId);
                if (attempt == maxAttempts) {
                    throw failure;
                }
                sleep(waitBeforeRetry(attempt));
            }
        }
    }

    // PSP'ye sor: bu siparişin parası çekildi mi?  true = çekildi, false = PSP bu isteği hiç görmedi
    public boolean wasCharged(String orderId) {
        try {
            http.get().uri("/charges/{key}", "charge-" + orderId).retrieve().body(String.class);
            return true;
        } catch (HttpClientErrorException.NotFound notFound) {
            return false;
        }
    }

    // Kaçıncı denemeden sonra ne kadar beklenecek?
    private long waitBeforeRetry(int attempt) {
        return switch (backoff) {
            case "fixed" -> backoffMs;                                    // hep aynı: herkes birlikte döner
            case "exponential-jitter" -> {
                long cap = backoffMs * (1L << (attempt - 1));             // taban × 1, 2, 4, 8 ...
                yield ThreadLocalRandom.current().nextLong(cap + 1);      // 0 ile cap arası rastgele
            }
            default -> 0;
        };
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private String send(String orderId, int amount, String idempotencyKey) {
        RestClient.RequestBodySpec request = http.post()
                .uri("/charges")
                .header("Content-Type", "application/json");
        if (sendIdempotencyKey) {
            request.header("Idempotency-Key", idempotencyKey);   // "bu isteği daha önce gördüysen tekrar yapma"
        }
        return request
                .body("{\"orderId\":\"%s\",\"amount\":%d}".formatted(orderId, amount))
                .retrieve()
                .body(String.class);
    }
}