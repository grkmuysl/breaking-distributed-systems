package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Fiyatın kaynağı order'ın menü kopyası. İstemcinin gönderdiği toplam yalnızca "müşteri bu tutarı gördü" onayı.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PricingTest {

    @LocalServerPort int port;
    @Autowired MenuCopyRepository menuCopy;
    @Autowired OrderRepository orders;
    @Autowired OutboxEventRepository outbox;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired JsonMapper json;

    record Response(int status, JsonNode body) {}

    @Test
    void menuChange_reachesTheCopy() {
        UUID pizza = UUID.randomUUID();

        menuItem(pizza, "pizza-place", "Margherita", 18000);
        menuItem(pizza, "pizza-place", "Margherita", 20000);

        // Aynı ürünün olayları aynı bölümde, sırayla gelir: kopyada son fiyat kalır
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(menuCopy.findById(pizza)).hasValueSatisfying(item ->
                        assertThat(item.getPriceKurus()).isEqualTo(20000)));
    }

    @Test
    void totalMatches_orderCreatedWithLinePrices() {
        UUID pizza = UUID.randomUUID();
        UUID ayran = UUID.randomUUID();
        menuItemReady(pizza, "pizza-place", "Margherita", 18000);
        menuItemReady(ayran, "pizza-place", "Ayran", 4000);

        // 2 × 180 + 1 × 40 = 400 TL
        Response response = place("ece", "pizza-place", 40000,
                line(pizza, 2), line(ayran, 1));

        assertThat(response.status()).isEqualTo(201);
        UUID orderId = UUID.fromString(response.body().get("id").asString());
        Order order = orders.findById(orderId).orElseThrow();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAYMENT_PENDING);
        assertThat(order.getTotalKurus()).isEqualTo(40000);
        assertThat(response.body().get("lines")).hasSize(2);
        assertThat(response.body().get("lines").get(0).get("unitPriceKurus").asLong()).isEqualTo(18000);
        assertThat(response.body().get("lines").get(0).get("quantity").asInt()).isEqualTo(2);
        // Ödemeden bloke edilecek tutar da hesaplanan toplam
        String authorize = outbox.findByAggregateId(orderId).stream()
                .filter(e -> e.getType().equals("AuthorizePayment")).findFirst().orElseThrow().getPayload();
        assertThat(json.readTree(authorize).get("amountKurus").asLong()).isEqualTo(40000);
    }

    @Test
    void priceChanged_409WithCurrentPrices_noOrder() {
        UUID pizza = UUID.randomUUID();
        menuItemReady(pizza, "pizza-place", "Margherita", 20000);
        long ordersBefore = orders.count();

        // Müşterinin ekranı eski: 180 TL görüyor
        Response response = place("fikret", "pizza-place", 18000, line(pizza, 1));

        assertThat(response.status()).isEqualTo(409);
        assertThat(response.body().get("totalKurus").asLong()).isEqualTo(20000);
        assertThat(response.body().get("lines").get(0).get("unitPriceKurus").asLong()).isEqualTo(20000);
        assertThat(orders.count()).isEqualTo(ordersBefore);
    }

    @Test
    void customerAcceptsNewTotal_orderCreated() {
        UUID pizza = UUID.randomUUID();
        menuItemReady(pizza, "pizza-place", "Margherita", 20000);
        Response refused = place("gizem", "pizza-place", 18000, line(pizza, 1));

        // Müşteri yeni toplamı onaylayıp tekrar gönderir
        long accepted = refused.body().get("totalKurus").asLong();
        Response response = place("gizem", "pizza-place", accepted, line(pizza, 1));

        assertThat(response.status()).isEqualTo(201);
    }

    @Test
    void unknownItem_400() {
        UUID unknown = UUID.randomUUID();
        Response response = place("hakan", "pizza-place", 18000, line(unknown, 1));

        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body().get("error").asString()).isEqualTo("UNKNOWN_ITEM");
        assertThat(response.body().get("itemId").asString()).isEqualTo(unknown.toString());
    }

    @Test
    void anotherRestaurantsItem_400() {
        UUID burger = UUID.randomUUID();
        menuItemReady(burger, "burger-place", "Cheeseburger", 1000);

        Response response = place("ipek", "pizza-place", 1000, line(burger, 1));

        // Order'ın gözünde pizza-place'te böyle bir ürün yok
        assertThat(response.status()).isEqualTo(400);
        assertThat(response.body().get("error").asString()).isEqualTo("UNKNOWN_ITEM");
        assertThat(response.body().get("itemId").asString()).isEqualTo(burger.toString());
    }

    @Test
    void invalidQuantity_400() {
        UUID pizza = UUID.randomUUID();
        menuItemReady(pizza, "pizza-place", "Margherita", 18000);

        assertThat(place("jale", "pizza-place", 0, line(pizza, 0)).status()).isEqualTo(400);
        assertThat(place("jale", "pizza-place", 0).status()).isEqualTo(400);   // hiç satır yok
    }

    @Test
    void priceChangesLater_orderKeepsItsPrices() {
        UUID pizza = UUID.randomUUID();
        menuItemReady(pizza, "pizza-place", "Margherita", 18000);
        UUID orderId = UUID.fromString(
                place("kemal", "pizza-place", 18000, line(pizza, 1)).body().get("id").asString());

        menuItem(pizza, "pizza-place", "Margherita", 25000);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(menuCopy.findById(pizza).orElseThrow().getPriceKurus()).isEqualTo(25000));

        // Sipariş verildiği anın fiyatını taşır (anlık görüntü)
        JsonNode fetched = get(orderId);
        assertThat(fetched.get("totalKurus").asLong()).isEqualTo(18000);
        assertThat(fetched.get("lines").get(0).get("unitPriceKurus").asLong()).isEqualTo(18000);
    }

    // Restoranın yayınlayacağı olayın aynısı: anahtar ürün kimliği
    private void menuItem(UUID itemId, String restaurantId, String name, long priceKurus) {
        kafka.send("restaurant.menu", itemId.toString(), """
                {"itemId":"%s","restaurantId":"%s","name":"%s","priceKurus":%d}"""
                .formatted(itemId, restaurantId, name, priceKurus));
    }

    private void menuItemReady(UUID itemId, String restaurantId, String name, long priceKurus) {
        menuItem(itemId, restaurantId, name, priceKurus);
        await().atMost(Duration.ofSeconds(15)).until(() -> menuCopy.existsById(itemId));
    }

    private static String line(UUID itemId, int quantity) {
        return """
                {"itemId":"%s","quantity":%d}""".formatted(itemId, quantity);
    }

    private Response place(String customerId, String restaurantId, long expectedTotalKurus, String... lines) {
        String body = """
                {"customerId":"%s","restaurantId":"%s","expectedTotalKurus":%d,"lines":[%s]}"""
                .formatted(customerId, restaurantId, expectedTotalKurus, String.join(",", lines));
        return RestClient.create("http://localhost:" + port)
                .post().uri("/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .body(body)
                .exchange((request, response) -> {
                    String text = new String(response.getBody().readAllBytes());
                    return new Response(response.getStatusCode().value(),
                            text.isBlank() ? null : json.readTree(text));
                });
    }

    private JsonNode get(UUID orderId) {
        return json.readTree(RestClient.create("http://localhost:" + port)
                .get().uri("/orders/{id}", orderId).retrieve().body(String.class));
    }
}