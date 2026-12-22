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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"server.tomcat.threads.max=10", "psp.timeout-ms=0", "psp.bulkhead.max-concurrent=5"})
class BulkheadTest {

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
    void slowPsp_onlyHalfTheWaitersBlocked_serviceStaysAlive() throws Exception {
        psp.respondAfter(15_000);                           // NoTimeoutTest'teki gibi: PSP 15 sn susuyor, timeout yok

        ExecutorService customers = Executors.newVirtualThreadPerTaskExecutor();
        List<Future<HttpResponse<String>>> payments = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            String body = "{\"orderId\":\"order-%d\",\"amount\":100}".formatted(i);
            payments.add(customers.submit(() -> post("/checkout", body)));
        }
        Thread.sleep(1000);

        long rejectedFast = payments.stream().filter(Future::isDone).count();
        System.out.println("PSP calls in progress: " + psp.arrivals().size() + ", customers already answered: " + rejectedFast);
        System.out.println("one of them got: " + payments.stream().filter(Future::isDone).findFirst().orElseThrow().get().body());

        long start = System.currentTimeMillis();
        HttpResponse<String> ping = ping();
        System.out.println("/ping answered in " + (System.currentTimeMillis() - start) + " ms");

        assertThat(psp.arrivals()).hasSize(5);              // PSP'yi bekleyen garson sayısı sınırlı
        assertThat(rejectedFast).isEqualTo(15);             // gerisi beklemeden "çekilmedi" cevabı aldı
        assertThat(ping.statusCode()).isEqualTo(200);       // 5 garson hâlâ boşta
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