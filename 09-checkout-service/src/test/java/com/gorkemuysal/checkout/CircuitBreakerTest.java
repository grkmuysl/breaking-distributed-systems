package com.gorkemuysal.checkout;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"psp.timeout-ms=500", "psp.breaker.open-ms=2000"})
class CircuitBreakerTest {

    static FakePsp psp = start();

    @DynamicPropertySource
    static void pspUrl(DynamicPropertyRegistry registry) {
        registry.add("psp.url", psp::url);
    }

    @AfterAll
    static void stopPsp() { psp.close(); }

    @LocalServerPort int port;
    final HttpClient http = HttpClient.newHttpClient();

    @Test
    void pspDown_breakerOpens_thenRecovers() throws Exception {
        psp.down(true);
        System.out.println("--- PSP DOWN");
        for (int i = 1; i <= 10; i++) {
            checkout("down-" + i);
        }
        int callsWhileDown = psp.arrivals().size();
        System.out.println("PSP received " + callsWhileDown + " of 10 calls");
        assertThat(callsWhileDown).isEqualTo(5);           // 5 başarısız çağrıdan sonra devre açıldı

        psp.down(false);
        System.out.println("--- PSP UP, waiting for the breaker");
        Thread.sleep(2_100);                               // açık kalma süresi doluyor
        HttpResponse<String> afterRecovery = checkout("after-recovery");
        assertThat(afterRecovery.statusCode()).isEqualTo(200);
    }

    private HttpResponse<String> checkout(String orderId) throws Exception {
        long start = System.currentTimeMillis();
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/checkout"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"orderId\":\"%s\",\"amount\":100}".formatted(orderId))).build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        System.out.printf("%-15s %d %-45s %4d ms%n", orderId, response.statusCode(), response.body(), System.currentTimeMillis() - start);
        return response;
    }

    private static FakePsp start() {
        try {
            return new FakePsp();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}