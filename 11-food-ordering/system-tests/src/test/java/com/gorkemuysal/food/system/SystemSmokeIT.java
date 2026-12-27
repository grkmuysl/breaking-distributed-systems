package com.gorkemuysal.food.system;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// İlk sistem testi: beş servis ayrı konteynerlerde ayakta ve Kafka üzerinden birbirleriyle konuşuyor.
// Kanıt: restoran menüye ürün ekler; ürün Kafka ile order'a ulaşır; order artık o ürünle sipariş alır.
class SystemSmokeIT {

    private static final HttpClient http = HttpClient.newHttpClient();

    @BeforeAll
    static void startSystem() {
        FoodSystem.start();
    }

    @Test
    void menuItemAddedAtRestaurant_reachesOrder_orderCanBePlaced() {
        UUID pizza = UUID.randomUUID();
        HttpResponse<String> menu = send("PUT",
                FoodSystem.url(FoodSystem.RESTAURANT) + "/restaurants/pizza-place/menu/" + pizza,
                """
                {"name":"Margherita","priceKurus":18000}""");
        assertThat(menu.statusCode()).isEqualTo(200);

        // Menü kopyası order'a Kafka ile gelene kadar sipariş 400 (UNKNOWN_ITEM) alır; gelince 201
        AtomicReference<HttpResponse<String>> placed = new AtomicReference<>();
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            placed.set(send("POST", FoodSystem.url(FoodSystem.ORDER) + "/orders", """
                    {"customerId":"zeynep","restaurantId":"pizza-place","expectedTotalKurus":18000,
                     "lines":[{"itemId":"%s","quantity":1}]}""".formatted(pizza)));
            assertThat(placed.get().statusCode()).isEqualTo(201);
        });
        assertThat(placed.get().body()).contains("\"totalKurus\":18000");
    }

    private static HttpResponse<String> send(String method, String url, String json) {
        try {
            return http.send(HttpRequest.newBuilder(URI.create(url))
                            .header("Content-Type", "application/json")
                            .header("Idempotency-Key", UUID.randomUUID().toString())
                            .method(method, HttpRequest.BodyPublishers.ofString(json))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}