package com.gorkemuysal.food.payment;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;

// Testler için küçük, gerçek bir HTTP sunucusu: bankayı taklit eder.
// "declined-card" müşterisinin kartını reddeder, diğerlerini onaylar.
// "slow-bank" müşterisinde kararı hemen verir (para bloke edilir) ama İLK cevabı 5 saniye geciktirir.
// "dead-bank" müşterisinin ödeme isteğine her seferinde 503 döner: sonuç hiç öğrenilemez.
// "slow-capture" müşterisinin parasını İLK tahsilat isteğinde hemen çeker ama cevabı 5 saniye geciktirir.
// "shaky-bank" müşterisinin blokesini kaldırma isteğine ilk seferde 503 döner, sonra kabul eder.
// Aynı Idempotency-Key ile gelen isteğe ilk cevabı tekrar döner (gerçek ödeme sağlayıcıları gibi).
public class FakeBank {

    private final HttpServer server;
    private final Map<String, String> resultsByKey = new ConcurrentHashMap<>();
    private final Map<String, String> customerRequestByKey = new ConcurrentHashMap<>();
    private final List<String> receivedKeys = new CopyOnWriteArrayList<>();
    private final Set<String> releasedAuthorizations = ConcurrentHashMap.newKeySet();
    private final Set<String> failedOnce = ConcurrentHashMap.newKeySet();
    private final Set<String> captureKeysSeen = ConcurrentHashMap.newKeySet();
    private final Map<String, Integer> chargesByAuthorization = new ConcurrentHashMap<>();
    private final Set<String> refundKeysSeen = ConcurrentHashMap.newKeySet();
    private final Map<String, Integer> refundsByAuthorization = new ConcurrentHashMap<>();

    public FakeBank() throws IOException {
        server = HttpServer.create(new InetSocketAddress(0), 0);

        server.createContext("/authorizations", exchange -> {
            String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            receivedKeys.add(key);
            customerRequestByKey.putIfAbsent(key, body);

            String decision = body.contains("declined-card") ? "DECLINED" : "APPROVED";
            String previous = resultsByKey.putIfAbsent(key, decision);
            String status = previous != null ? previous : decision;

            if (previous == null && body.contains("slow-bank")) {
                sleep(5000);   // işlem yapıldı, ama ilk cevap yolda gecikiyor
            }
            if (body.contains("dead-bank")) {
                respond(exchange, 503, "{}");   // banka bu müşteri için hiç cevap veremiyor
                return;
            }
            respond(exchange, 200, "{\"status\":\"" + status + "\"}");
        });

        server.createContext("/releases", exchange -> {
            String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            receivedKeys.add(key);
            // {"authorization":"authorize-..."} içinden bloke anahtarını çıkar
            String authorization = body.replaceAll(".*\"authorization\"\\s*:\\s*\"([^\"]+)\".*", "$1");

            String original = customerRequestByKey.getOrDefault(authorization, "");
            if (original.contains("shaky-bank") && failedOnce.add(authorization)) {
                respond(exchange, 503, "{}");   // banka o an hizmet veremiyor
                return;
            }
            releasedAuthorizations.add(authorization);   // bloke yoksa da "tamam" der
            respond(exchange, 200, "{}");
        });

        server.createContext("/captures", exchange -> {
            String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            receivedKeys.add(key);
            String authorization = body.replaceAll(".*\"authorization\"\\s*:\\s*\"([^\"]+)\".*", "$1");

            boolean firstTime = captureKeysSeen.add(key);
            if (firstTime) {
                chargesByAuthorization.merge(authorization, 1, Integer::sum);   // para gerçekten çekildi
            }
            String original = customerRequestByKey.getOrDefault(authorization, "");
            if (firstTime && original.contains("slow-capture")) {
                sleep(5000);   // çekildi, ama ilk cevap yolda gecikiyor
            }
            respond(exchange, 200, "{}");   // aynı anahtar tekrar gelirse: "zaten çektim", yeniden çekmez
        });

        server.createContext("/refunds", exchange -> {
            String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            receivedKeys.add(key);
            String authorization = body.replaceAll(".*\"authorization\"\\s*:\\s*\"([^\"]+)\".*", "$1");

            if (refundKeysSeen.add(key)) {
                refundsByAuthorization.merge(authorization, 1, Integer::sum);   // para müşteriye geri döndü
            }
            respond(exchange, 200, "{}");   // aynı anahtar tekrar gelirse: "zaten iade ettim"
        });

        server.setExecutor(Executors.newCachedThreadPool());   // yavaş bir istek diğerlerini bekletmesin
        server.start();
    }

    public String url() {
        return "http://localhost:" + server.getAddress().getPort();
    }

    public List<String> receivedKeys() {
        return receivedKeys;
    }

    public Set<String> releasedAuthorizations() {
        return releasedAuthorizations;
    }

    // Bu bloke için müşteriden kaç kez para çekildi
    public int chargesFor(String authorization) {
        return chargesByAuthorization.getOrDefault(authorization, 0);
    }

    // Bu bloke için müşteriye kaç kez iade yapıldı
    public int refundsFor(String authorization) {
        return refundsByAuthorization.getOrDefault(authorization, 0);
    }

    private static void respond(HttpExchange exchange, int code, String json) throws IOException {
        byte[] response = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, response.length);
        exchange.getResponseBody().write(response);
        exchange.close();
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void stop() {
        server.stop(0);
    }
}