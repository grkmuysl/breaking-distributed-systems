package com.gorkemuysal.checkout;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"psp.timeout-ms=500", "reconciliation.interval-ms=500"})
class ReconciliationTest {

    static FakePsp psp = start();

    @DynamicPropertySource
    static void pspUrl(DynamicPropertyRegistry registry) {
        registry.add("psp.url", psp::url);
    }

    @AfterAll
    static void stopPsp() { psp.close(); }

    @LocalServerPort int port;
    @Autowired PaymentRepository payments;
    final HttpClient http = HttpClient.newHttpClient();

    @Test
    void chargedButAnswerLost_becomesPaid() throws Exception {
        psp.loseNextResponses(1);                           // PSP parayı çekiyor ama cevap yolda kayboluyor

        HttpResponse<String> response = checkout("alice");
        System.out.println("alice got: " + response.statusCode() + " " + response.body());
        assertThat(response.statusCode()).isEqualTo(504);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(status("alice")).isEqualTo(PaymentStatus.PAID));
        assertThat(psp.chargesFor("alice")).isEqualTo(1);  // job sadece sordu, tekrar çekmedi
    }

    @Test
    void neverReachedPsp_becomesNotCharged() throws Exception {
        psp.down(true);                                     // PSP çökük: istek işlenmiyor
        HttpResponse<String> response = checkout("bob");
        System.out.println("bob got: " + response.statusCode() + " " + response.body());
        assertThat(response.statusCode()).isEqualTo(504);
        psp.down(false);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(status("bob")).isEqualTo(PaymentStatus.NOT_CHARGED));
        assertThat(psp.chargesFor("bob")).isZero();
    }

    private PaymentStatus status(String orderId) {
        return payments.findById(orderId).orElseThrow().getStatus();
    }

    private HttpResponse<String> checkout(String orderId) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/checkout"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"orderId\":\"%s\",\"amount\":100}".formatted(orderId))).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static FakePsp start() {
        try {
            return new FakePsp();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}