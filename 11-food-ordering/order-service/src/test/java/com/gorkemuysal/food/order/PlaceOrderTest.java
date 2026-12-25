package com.gorkemuysal.food.order;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PlaceOrderTest {

    @LocalServerPort int port;

    @Test
    void newOrderWaitsForPayment() {
        RestClient http = RestClient.create("http://localhost:" + port);

        Map<?, ?> created = http.post().uri("/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("customerId", "alice", "restaurantId", "pizza-place", "totalKurus", 25050))
                .retrieve()
                .body(Map.class);

        Map<?, ?> fetched = http.get().uri("/orders/{id}", created.get("id"))
                .retrieve()
                .body(Map.class);

        assertThat(fetched.get("status")).isEqualTo("PAYMENT_PENDING");
        assertThat(fetched.get("totalKurus")).isEqualTo(25050);
    }
}