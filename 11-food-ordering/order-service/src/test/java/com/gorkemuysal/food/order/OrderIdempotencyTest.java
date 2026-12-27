package com.gorkemuysal.food.order;

import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;

// Mobil uygulama "Sipariş ver"e basıldığında bir anahtar üretir ve cevap alamazsa AYNI anahtarla tekrar dener.
// Order, siparişi veritabanına yazıp cevabı gönderemeden ölmüş olabilir: tekrar deneme yeni bir sipariş
// (ve yeni bir bloke) yaratmamalı, ilk siparişi dönmeli.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OrderIdempotencyTest {

    @LocalServerPort int port;
    @Autowired MenuCopyRepository menuCopy;
    @Autowired OrderRepository orders;
    @Autowired OutboxEventRepository outbox;
    @Autowired JsonMapper json;

    record Response(int status, String body) {
        UUID orderId() {
            return UUID.fromString(body.replaceAll(".*\"id\":\"([^\"]+)\".*", "$1"));
        }
    }

    @Test
    void sameKeyTwice_oneOrder_onePaymentCommand() {
        UUID pizza = pizza();
        String key = UUID.randomUUID().toString();
        long ordersBefore = orders.count();

        Response first = place(key, pizza);
        Response retry = place(key, pizza);   // ilk cevap yolda kayboldu, uygulama tekrar dener

        assertThat(first.status()).isEqualTo(201);
        assertThat(retry.status()).isEqualTo(201);
        assertThat(retry.orderId()).isEqualTo(first.orderId());
        assertThat(orders.count()).isEqualTo(ordersBefore + 1);
        assertThat(outbox.findByAggregateId(first.orderId()))
                .filteredOn(e -> e.getType().equals("AuthorizePayment")).hasSize(1);
    }

    @Test
    void differentKeys_twoOrders() {
        UUID pizza = pizza();

        // Müşteri gerçekten iki kez sipariş veriyor: iki ayrı basış, iki ayrı anahtar
        assertThat(place(UUID.randomUUID().toString(), pizza).orderId())
                .isNotEqualTo(place(UUID.randomUUID().toString(), pizza).orderId());
    }

    @Test
    void sameKeyAtTheSameMoment_stillOneOrder() throws Exception {
        UUID pizza = pizza();

        // Önce "var mı?" diye bakıp yoksa yazmak yetmez: iki istek aynı anda bakar, ikisi de "yok" görür.
        // Son söz veritabanının benzersizlik kısıtında. 20 tur, her turda aynı anahtarla iki eşzamanlı istek.
        for (int round = 0; round < 20; round++) {
            String key = UUID.randomUUID().toString();
            long ordersBefore = orders.count();
            CountDownLatch go = new CountDownLatch(1);
            List<CompletableFuture<Response>> both = List.of(
                    CompletableFuture.supplyAsync(() -> { await(go); return place(key, pizza); }),
                    CompletableFuture.supplyAsync(() -> { await(go); return place(key, pizza); }));
            go.countDown();

            Response a = both.get(0).join();
            Response b = both.get(1).join();
            assertThat(a.status()).as("tur %d", round).isEqualTo(201);
            assertThat(b.status()).as("tur %d", round).isEqualTo(201);
            assertThat(a.orderId()).as("tur %d", round).isEqualTo(b.orderId());
            assertThat(orders.count()).as("tur %d", round).isEqualTo(ordersBefore + 1);
        }
    }

    @Test
    void sameKeyDifferentCart_422_noSecondOrder() {
        UUID pizza = pizza();
        UUID ayran = item("Ayran", 4000);
        String key = UUID.randomUUID().toString();
        Response first = place(key, pizza);
        long ordersAfterFirst = orders.count();

        // Cevap gelmeden müşteri sepete ayran ekledi, uygulama yanlışlıkla AYNI anahtarla gönderdi
        Response changed = send(key, """
                {"customerId":"emre","restaurantId":"pizza-place","expectedTotalKurus":22000,
                 "lines":[{"itemId":"%s","quantity":1},{"itemId":"%s","quantity":1}]}""".formatted(pizza, ayran));

        // Sessizce ilk siparişi (ayransız) dönmek müşteriyi yanıltır: açık hata
        assertThat(changed.status()).isEqualTo(422);
        assertThat(changed.body()).contains("IDEMPOTENCY_KEY_REUSED");
        assertThat(orders.count()).isEqualTo(ordersAfterFirst);
        // İlk sipariş yerinde; aynı sepetle tekrar deneme hâlâ onu alır
        assertThat(place(key, pizza).orderId()).isEqualTo(first.orderId());
    }

    @Test
    void sameCartLinesInAnotherOrder_sameOrder() {
        UUID pizza = pizza();
        UUID ayran = item("Ayran", 4000);
        String key = UUID.randomUUID().toString();

        // Satırların sırası sepetin anlamını değiştirmez: parmak izi aynı olmalı
        Response first = send(key, """
                {"customerId":"emre","restaurantId":"pizza-place","expectedTotalKurus":22000,
                 "lines":[{"itemId":"%s","quantity":1},{"itemId":"%s","quantity":1}]}""".formatted(pizza, ayran));
        Response retry = send(key, """
                {"customerId":"emre","restaurantId":"pizza-place","expectedTotalKurus":22000,
                 "lines":[{"itemId":"%s","quantity":1},{"itemId":"%s","quantity":1}]}""".formatted(ayran, pizza));

        assertThat(first.status()).isEqualTo(201);
        assertThat(retry.status()).isEqualTo(201);
        assertThat(retry.orderId()).isEqualTo(first.orderId());
    }

    @Test
    void anotherCustomerWithMyKey_getsTheirOwnOrder() {
        UUID pizza = pizza();
        String key = UUID.randomUUID().toString();
        Response mine = place(key, pizza);   // emre

        // Başka bir müşteri (tesadüfen ya da bilerek) aynı anahtarı kullanıyor. Anahtar müşteri başına:
        // onun için bu anahtar yeni, kendi siparişini alır; benim siparişim ona hiç görünmez.
        Response theirs = send(key, """
                {"customerId":"gizem","restaurantId":"pizza-place","expectedTotalKurus":18000,
                 "lines":[{"itemId":"%s","quantity":1}]}""".formatted(pizza));

        assertThat(theirs.status()).isEqualTo(201);
        assertThat(theirs.orderId()).isNotEqualTo(mine.orderId());
        assertThat(theirs.body()).contains("\"customerId\":\"gizem\"").doesNotContain(mine.orderId().toString());
    }

    @Test
    void keyReused422_doesNotRevealTheOrder() {
        UUID pizza = pizza();
        UUID ayran = item("Ayran", 4000);
        String key = UUID.randomUUID().toString();
        Response first = place(key, pizza);

        Response changed = send(key, """
                {"customerId":"emre","restaurantId":"pizza-place","expectedTotalKurus":22000,
                 "lines":[{"itemId":"%s","quantity":1},{"itemId":"%s","quantity":1}]}""".formatted(pizza, ayran));

        // Hata yalnızca "bu anahtar başka bir istek için kullanıldı" der; hangi sipariş olduğunu söylemez
        assertThat(changed.status()).isEqualTo(422);
        assertThat(changed.body()).doesNotContain(first.orderId().toString());
    }

    @Test
    void missingKey_400() {
        // Anahtarsız istek tekrar denenemez: güvenle tekrar denenebilmesi için anahtar zorunlu
        Response response = send(null, """
                {"customerId":"emre","restaurantId":"pizza-place","expectedTotalKurus":18000,
                 "lines":[{"itemId":"%s","quantity":1}]}""".formatted(pizza()));

        assertThat(response.status()).isEqualTo(400);
    }

    private UUID pizza() {
        return item("Margherita", 18000);
    }

    private UUID item(String name, long priceKurus) {
        UUID item = UUID.randomUUID();
        menuCopy.save(new MenuCopyItem(item, "pizza-place", name, priceKurus));
        return item;
    }

    private Response place(String key, UUID item) {
        return send(key, """
                {"customerId":"emre","restaurantId":"pizza-place","expectedTotalKurus":18000,
                 "lines":[{"itemId":"%s","quantity":1}]}""".formatted(item));
    }

    private Response send(String key, String body) {
        var request = RestClient.create("http://localhost:" + port)
                .post().uri("/orders")
                .contentType(MediaType.APPLICATION_JSON);
        if (key != null) {
            request = request.header("Idempotency-Key", key);
        }
        return request.body(body).exchange((req, response) ->
                new Response(response.getStatusCode().value(), new String(response.getBody().readAllBytes())));
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}