package com.gorkemuysal.food.system;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.testcontainers.Testcontainers;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// Test sürecinin içinde çalışan sahte banka. Konteynerler ona "host.testcontainers.internal" adıyla ulaşır.
// Gerçek bir banka gibi Idempotency-Key'e uyar: aynı anahtarla gelen ikinci istek yeni bloke açmaz, ilk cevabı döner.
// Testler bankanın sayaçlarına bakarak "para kaç kez bloke edildi?" sorusunu cevaplar.
final class FakeBank {

    private static final Pattern CUSTOMER = Pattern.compile("\"customerId\"\\s*:\\s*\"([^\"]+)\"");

    private final int port;
    private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();   // anahtar → kaç istek geldi
    private final Set<String> holds = ConcurrentHashMap.newKeySet();              // bloke açılmış anahtarlar
    private final Set<String> approves = ConcurrentHashMap.newKeySet();           // onaylanacak müşteriler
    private final Set<String> freezeOnce = ConcurrentHashMap.newKeySet();         // ilk isteği askıda kalacaklar
    private final CountDownLatch unfreeze = new CountDownLatch(1);

    private FakeBank(int port) {
        this.port = port;
    }

    static FakeBank start() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
            FakeBank bank = new FakeBank(server.getAddress().getPort());
            server.createContext("/authorizations", bank::authorize);
            server.createContext("/", exchange -> reply(exchange, 200, "{}"));   // release, capture, refund: hep "tamam"
            server.setExecutor(java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor());
            server.start();
            Testcontainers.exposeHostPorts(bank.port);   // konteynerlerin bu porta ulaşabilmesi için
            return bank;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    String url() {
        return "http://host.testcontainers.internal:" + port;
    }

    // Bu müşterinin ödemeleri onaylanır. Tanımadığı müşterilere banka 503 döner: sonuç bilinmiyor, ödeme PENDING kalır.
    void approve(String customerId) {
        approves.add(customerId);
    }

    // Onaylanır, ama ilk istekte banka blokeyi açtıktan SONRA cevap vermeden bekler: çağıran taraf cevabı hiç görmez.
    void approveButFreezeFirstReply(String customerId) {
        approves.add(customerId);
        freezeOnce.add(customerId);
    }

    int calls(String key) {
        return calls.getOrDefault(key, new AtomicInteger()).get();
    }

    boolean hasHold(String key) {
        return holds.contains(key);
    }

    // Bu anahtarla BAŞLAYAN kaç bloke var. Tam eşleşme değil: çağıran yanlışlıkla anahtarı değiştirirse
    // (ör. sonuna rastgele bir şey eklerse) banka bunu yeni işlem sayar; o fazladan blokeleri de görmek istiyoruz.
    long holdCount(String keyPrefix) {
        return holds.stream().filter(k -> k.startsWith(keyPrefix)).count();
    }

    private void authorize(HttpExchange exchange) throws IOException {
        String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        calls.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
        Matcher customer = CUSTOMER.matcher(body);
        String customerId = customer.find() ? customer.group(1) : "";

        if (!approves.contains(customerId)) {
            reply(exchange, 503, "{}");
            return;
        }
        holds.add(key);   // Set: aynı anahtar ikinci kez bloke açmaz
        if (freezeOnce.remove(customerId)) {
            try {
                unfreeze.await(60, TimeUnit.SECONDS);   // cevap yok; çağıran ya zaman aşımına düşer ya da ölür
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        reply(exchange, 200, "{\"status\":\"APPROVED\"}");
    }

    private static void reply(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        try {
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        } catch (IOException e) {
            // çağıran gitmiş (ör. öldürüldü): cevabı alacak kimse yok
        } finally {
            exchange.close();
        }
    }
}