package com.gorkemuysal.trip;

import com.gorkemuysal.trip.orchestrator.SagaStatus;
import com.gorkemuysal.trip.orchestrator.TripSagaRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "car.availability=0.7")
@DirtiesContext
class MetricsTest {

    @Autowired TripSagaRepository sagas;
    @LocalServerPort int port;
    final HttpClient http = HttpClient.newHttpClient();

    @Test
    void sagaMetrics_onPrometheusEndpoint() throws Exception {
        List<String> trips = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            trips.add(post("/trips?userId=user-" + i));     // %30 ihtimalle araç yok: bazıları geri dönecek
        }
        await().atMost(Duration.ofSeconds(30)).until(() -> trips.stream().allMatch(id ->
                Set.of(SagaStatus.COMPLETED, SagaStatus.FAILED).contains(sagas.findById(id).orElseThrow().getStatus())));

        String metrics = get("/actuator/prometheus");
        metrics.lines()
                .filter(l -> l.startsWith("saga_duration_seconds_count") || l.startsWith("saga_duration_seconds_sum")
                        || l.startsWith("saga_duration_seconds_max") || l.startsWith("kafka_consumer_fetch_manager_records_lag_max"))
                .forEach(System.out::println);

        assertThat(metrics).contains("saga_duration_seconds_count{outcome=\"completed\"");
        assertThat(metrics).contains("saga_duration_seconds_count{outcome=\"failed\"");
    }

    private String post(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString()).body();
    }

    private String get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString()).body();
    }
}