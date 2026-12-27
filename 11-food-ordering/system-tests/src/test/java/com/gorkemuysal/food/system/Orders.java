package com.gorkemuysal.food.system;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Sistem testlerinin ortak adımı: restorana 90 TL'lik bir ürün ekle, ürün order'a ulaşınca sipariş ver.
final class Orders {

    private static final HttpClient http = HttpClient.newHttpClient();

    private Orders() {
    }

    static UUID place(String customerId, String restaurantId) {
        return place(customerId, restaurantId, addMenuItem(restaurantId));
    }

    // Restorana 90 TL'lik bir ürün ekler, ürünün id'sini döner. Ürün order'a Kafka ile, biraz sonra ulaşır.
    static UUID addMenuItem(String restaurantId) {
        UUID item = UUID.randomUUID();
        send("PUT", FoodSystem.url(FoodSystem.RESTAURANT) + "/restaurants/" + restaurantId + "/menu/" + item,
                """
                {"name":"Lahmacun","priceKurus":9000}""");
        return item;
    }

    static UUID place(String customerId, String restaurantId, UUID item) {
        // Menü kopyası order'a Kafka ile gelene kadar sipariş 400 (UNKNOWN_ITEM) alır; gelince 201
        AtomicReference<HttpResponse<String>> placed = new AtomicReference<>();
        // Anahtar döngünün DIŞINDA, bir kez üretilir: bütün tekrar denemeler aynı anahtarı taşır. Order isteği
        // işleyip cevap veremeden ölürse, tekrar deneme yeni bir sipariş değil ilk siparişi alır.
        String idempotencyKey = UUID.randomUUID().toString();
        // ignoreExceptions: order o an ölü olabilir (kaos testi); bağlantı hatası da "henüz değil" sayılır
        await().atMost(Duration.ofSeconds(90)).ignoreExceptions().untilAsserted(() -> {
            placed.set(send("POST", FoodSystem.url(FoodSystem.ORDER) + "/orders", idempotencyKey, """
                    {"customerId":"%s","restaurantId":"%s","expectedTotalKurus":9000,
                     "lines":[{"itemId":"%s","quantity":1}]}""".formatted(customerId, restaurantId, item)));
            assertThat(placed.get().statusCode()).isEqualTo(201);
        });
        Matcher id = Pattern.compile("\"id\":\"([0-9a-f-]{36})\"").matcher(placed.get().body());
        assertThat(id.find()).as("sipariş cevabında id: " + placed.get().body()).isTrue();
        return UUID.fromString(id.group(1));
    }

    static HttpResponse<String> send(String method, String url, String json) {
        return send(method, url, null, json);
    }

    // idempotencyKey null ise başlık gönderilmez
    static HttpResponse<String> send(String method, String url, String idempotencyKey, String json) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(json));
        if (idempotencyKey != null) {
            request.header("Idempotency-Key", idempotencyKey);
        }
        try {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}