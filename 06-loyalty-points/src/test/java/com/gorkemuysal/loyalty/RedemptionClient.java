package com.gorkemuysal.loyalty;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

// Testlerde gerçek HTTP istekleri gönderen küçük istemci
class RedemptionClient {

    private final HttpClient http = HttpClient.newHttpClient();
    private final int port;

    RedemptionClient(int port) {
        this.port = port;
    }

    HttpResponse<String> redeem(String userId, String idempotencyKey, int points) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/users/" + userId + "/redemptions"))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofString("{\"points\":" + points + "}"))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    // Aynı isteği iki thread'den aynı anda gönder (ör. istemci timeout'ta beklemeden retry etti)
    List<HttpResponse<String>> redeemTwiceConcurrently(String userId, String idempotencyKey, int points) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<HttpResponse<String>> a = pool.submit(() -> { start.await(); return redeem(userId, idempotencyKey, points); });
            Future<HttpResponse<String>> b = pool.submit(() -> { start.await(); return redeem(userId, idempotencyKey, points); });
            start.countDown();
            return List.of(a.get(), b.get());
        }
    }
}