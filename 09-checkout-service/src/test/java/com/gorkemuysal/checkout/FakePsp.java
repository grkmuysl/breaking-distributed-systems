package com.gorkemuysal.checkout;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// Dışarıdaki ödeme sağlayıcısını taklit eden küçük HTTP sunucusu (sadece testlerde)
class FakePsp implements AutoCloseable {

    private static final Pattern ORDER_ID = Pattern.compile("\"orderId\":\"([^\"]+)\"");

    private final HttpServer server;
    private final AtomicInteger charges = new AtomicInteger();
    private final Map<String, AtomicInteger> chargesPerOrder = new ConcurrentHashMap<>();
    private final Map<String, String> processedKeys = new ConcurrentHashMap<>();   // Idempotency-Key → yanıt
    private final AtomicInteger responsesToLose = new AtomicInteger();
    private volatile long delayMs = 0;
    private volatile int capacity = Integer.MAX_VALUE;                              // aynı anda işleyebildiği istek
    private final AtomicInteger rejected = new AtomicInteger();
    private final ConcurrentLinkedQueue<Long> arrivals = new ConcurrentLinkedQueue<>();   // istek geliş zamanları
    private final AtomicInteger inFlight = new AtomicInteger();
    private volatile boolean down = false;

    FakePsp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(0), 0);   // boş bir port
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/charges", exchange -> {

            if (exchange.getRequestMethod().equals("GET")) {   // GET /charges/{key}: bu ödeme yapıldı mı?
                String key = exchange.getRequestURI().getPath().substring("/charges/".length());
                String known = processedKeys.get(key);
                if (known == null) {
                    exchange.sendResponseHeaders(404, -1);
                } else {
                    byte[] body = known.getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                }
                exchange.close();
                return;
            }

            String request = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
            arrivals.add(System.currentTimeMillis());
            if (down) {                                     // çökük: cevap vermeden bekletir
                sleep(5_000);
                exchange.sendResponseHeaders(503, -1);
                exchange.close();
                return;
            }

            if (inFlight.incrementAndGet() > capacity) {               // aşırı yük: hemen reddeder
                inFlight.decrementAndGet();
                rejected.incrementAndGet();
                exchange.sendResponseHeaders(503, -1);
                exchange.close();
                return;
            }
            String response = "{\"status\":\"PAID\"}";

            if (key == null || processedKeys.putIfAbsent(key, response) == null) {   // bu key ilk kez geldi
                charges.incrementAndGet();
                chargesPerOrder.computeIfAbsent(orderId(request), id -> new AtomicInteger()).incrementAndGet();
                sleep(delayMs);
                if (responsesToLose.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    sleep(5_000);   // para çekildi ama yanıt yolda kayboldu
                }
            }
            inFlight.decrementAndGet();
            byte[] body = response.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
    }

    String url() { return "http://localhost:" + server.getAddress().getPort(); }

    void respondAfter(long ms) { this.delayMs = ms; }

    // Sıradaki n isteği işle ama yanıtını geciktir (istemci timeout'a düşsün)
    void loseNextResponses(int n) { responsesToLose.set(n); }

    int charges() { return charges.get(); }

    // Aynı anda en fazla bu kadar isteği işle, fazlasını 503 ile reddet
    void capacity(int requests) { this.capacity = requests; }

    int rejected() { return rejected.get(); }

    void down(boolean down) { this.down = down; }

    List<Long> arrivals() { return List.copyOf(arrivals); }

    void resetStats() {
        arrivals.clear();
        rejected.set(0);
    }

    int chargesFor(String orderId) {
        AtomicInteger count = chargesPerOrder.get(orderId);
        return count == null ? 0 : count.get();
    }

    @Override
    public void close() { server.stop(0); }

    private static String orderId(String request) {
        Matcher m = ORDER_ID.matcher(request);
        return m.find() ? m.group(1) : "?";
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}