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
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"server.tomcat.threads.max=10", "psp.timeout-ms=0", "psp.bulkhead.max-concurrent=100"})   // küçük havuz, timeout ve bulkhead yok
class NoTimeoutTest {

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
    void slowPsp_freezesWholeService() throws Exception {
        assertThat(ping().statusCode()).isEqualTo(200);   // önce her şey yolunda
        psp.respondAfter(15_000);                           // PSP 15 saniye susuyor

        ExecutorService customers = Executors.newVirtualThreadPerTaskExecutor();
        for (int i = 0; i < 20; i++) {                     // 20 müşteri ödeme yapıyor
            String body = "{\"orderId\":\"order-%d\",\"amount\":100}".formatted(i);
            customers.submit(() -> post("/checkout", body));
        }
        Thread.sleep(1000);
        System.out.println("PSP calls in progress: " + psp.charges());

        long start = System.currentTimeMillis();
        assertThatThrownBy(this::ping).isInstanceOf(HttpTimeoutException.class);   // ping bile cevap alamıyor
        System.out.println("/ping got no answer in " + (System.currentTimeMillis() - start) + " ms");
        customers.shutdownNow();
    }

    private HttpResponse<String> ping() throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/ping"))
                .timeout(Duration.ofSeconds(3)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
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