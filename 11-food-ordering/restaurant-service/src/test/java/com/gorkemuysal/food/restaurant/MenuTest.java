package com.gorkemuysal.food.restaurant;

import com.gorkemuysal.food.messaging.OutboxEvent;
import com.gorkemuysal.food.messaging.OutboxEventRepository;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

// Menü restoranın verisi. Her değişiklik restaurant.menu'ye yayınlanır; diğer servisler kendi kopyalarını bundan tutar.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MenuTest {

    @LocalServerPort int port;
    @Autowired MenuItemRepository menu;
    @Autowired OutboxEventRepository outbox;
    @Autowired KafkaAdmin kafkaAdmin;
    @Autowired JsonMapper json;

    @Test
    void priceSet_savedAndPublished() {
        UUID itemId = UUID.randomUUID();

        assertThat(put(itemId, "Margherita", 18000)).isEqualTo(200);

        assertThat(menu.findById(itemId).orElseThrow().getPriceKurus()).isEqualTo(18000);
        assertThat(events(itemId)).hasSize(1);
        assertThat(json.readTree(events(itemId).getFirst().getPayload()).get("priceKurus").asLong())
                .isEqualTo(18000);
    }

    @Test
    void priceChanged_eachChangePublished() {
        UUID itemId = UUID.randomUUID();
        put(itemId, "Margherita", 18000);

        assertThat(put(itemId, "Margherita", 20000)).isEqualTo(200);

        assertThat(menu.findById(itemId).orElseThrow().getPriceKurus()).isEqualTo(20000);
        assertThat(events(itemId)).hasSize(2);
    }

    @Test
    void invalidPrice_refused_nothingPublished() {
        UUID itemId = UUID.randomUUID();

        assertThat(put(itemId, "Margherita", 0)).isEqualTo(400);

        assertThat(menu.findById(itemId)).isEmpty();
        assertThat(events(itemId)).isEmpty();
    }

    @Test
    void anotherRestaurantsItem_refused() {
        UUID itemId = UUID.randomUUID();
        put("pizza-place", itemId, "Margherita", 18000);

        assertThat(put("burger-place", itemId, "Margherita", 1)).isEqualTo(409);

        assertThat(menu.findById(itemId).orElseThrow().getPriceKurus()).isEqualTo(18000);
        assertThat(events(itemId)).hasSize(1);
    }

    @Test
    void menuTopic_isCompacted() throws Exception {
        // Sıkıştırılmış topic: her ürün için yalnızca SON değer kalıcı olarak saklanır.
        // Order'ın yeni bir kopyası topic'i baştan okuyarak menünün tamamını öğrenebilir.
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, "restaurant.menu");
            String policy = admin.describeConfigs(Set.of(topic)).all().get()
                    .get(topic).get("cleanup.policy").value();
            assertThat(policy).isEqualTo("compact");
        }
    }

    private int put(UUID itemId, String name, long priceKurus) {
        return put("pizza-place", itemId, name, priceKurus);
    }

    private int put(String restaurantId, UUID itemId, String name, long priceKurus) {
        return RestClient.create("http://localhost:" + port)
                .put().uri("/restaurants/{restaurantId}/menu/{itemId}", restaurantId, itemId)
                .contentType(MediaType.APPLICATION_JSON)
                .body("""
                        {"name":"%s","priceKurus":%d}""".formatted(name, priceKurus))
                .exchange((request, response) -> response.getStatusCode().value());
    }

    private List<OutboxEvent> events(UUID itemId) {
        return outbox.findByAggregateId(itemId).stream()
                .filter(e -> e.getTopic().equals("restaurant.menu"))
                .toList();
    }
}