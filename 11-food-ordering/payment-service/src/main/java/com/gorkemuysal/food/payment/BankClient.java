package com.gorkemuysal.food.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

// Dış dünyadaki bankayla konuşan tek sınıf
@Component
class BankClient {

    private static final Logger log = LoggerFactory.getLogger(BankClient.class);

    enum Result { APPROVED, DECLINED }

    record BankResponse(Result status) {}

    private final RestClient http;

    BankClient(@Value("${bank.url}") String bankUrl, @Value("${bank.timeout:2s}") Duration timeout) {
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(timeout).build());
        factory.setReadTimeout(timeout);   // cevap bu sürede gelmezse beklemeyi bırak
        this.http = RestClient.builder().baseUrl(bankUrl).requestFactory(factory).build();
    }

    // Idempotency-Key: aynı anahtarla gelen ikinci isteği banka yeni işlem saymaz, ilk cevabı döner.
    // Boş dönerse sonuç BİLİNMİYOR: istek bankaya ulaşmamış da olabilir, banka işlemi yapmış da olabilir.
    Optional<Result> authorize(String idempotencyKey, String customerId, long amountKurus) {
        try {
            BankResponse response = http.post().uri("/authorizations")
                    .header("Idempotency-Key", idempotencyKey)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("customerId", customerId, "amountKurus", amountKurus))
                    .retrieve()
                    .body(BankResponse.class);
            return Optional.of(response.status());
        } catch (ResourceAccessException | HttpServerErrorException e) {
            // zaman aşımı, bağlantı kopması ya da bankanın kendi hatası
            log.warn("bank result unknown for {}: {}", idempotencyKey, e.getMessage());
            return Optional.empty();
        }
    }

    // Blokeyi kaldır. Bloke hiç yoksa banka yine "tamam" der; bu yüzden koşulsuz gönderilebilir.
    // false: banka onaylamadı ya da cevap gelmedi; daha sonra aynı anahtarla tekrar denenmeli.
    boolean release(String authorizationKey) {
        try {
            http.post().uri("/releases")
                    .header("Idempotency-Key", "release-" + authorizationKey)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("authorization", authorizationKey))
                    .retrieve()
                    .toBodilessEntity();
            return true;
        } catch (ResourceAccessException | HttpServerErrorException e) {
            log.warn("bank release not confirmed for {}: {}", authorizationKey, e.getMessage());
            return false;
        }
    }

    // Bloke edilen parayı tahsil et. Anahtar bloke anahtarından türer: aynı bloke için her tahsilat
    // isteği aynı anahtarı taşır, banka ikinciyi yeni bir çekim saymaz.
    // false: banka onaylamadı ya da cevap gelmedi; daha sonra aynı anahtarla tekrar denenmeli.
    boolean capture(String authorizationKey, long amountKurus) {
        try {
            http.post().uri("/captures")
                    .header("Idempotency-Key", "capture-" + authorizationKey)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("authorization", authorizationKey, "amountKurus", amountKurus))
                    .retrieve()
                    .toBodilessEntity();
            return true;
        } catch (ResourceAccessException | HttpServerErrorException e) {
            log.warn("bank capture not confirmed for {}: {}", authorizationKey, e.getMessage());
            return false;
        }
    }

    // Tahsil edilen parayı müşteriye geri ver. Anahtar bloke anahtarından türer: aynı sipariş için
    // her iade isteği aynı anahtarı taşır, banka ikinciyi yeni bir iade saymaz.
    // false: banka onaylamadı ya da cevap gelmedi; daha sonra aynı anahtarla tekrar denenmeli.
    boolean refund(String authorizationKey, long amountKurus) {
        try {
            http.post().uri("/refunds")
                    .header("Idempotency-Key", "refund-" + authorizationKey)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("authorization", authorizationKey, "amountKurus", amountKurus))
                    .retrieve()
                    .toBodilessEntity();
            return true;
        } catch (ResourceAccessException | HttpServerErrorException e) {
            log.warn("bank refund not confirmed for {}: {}", authorizationKey, e.getMessage());
            return false;
        }
    }
}