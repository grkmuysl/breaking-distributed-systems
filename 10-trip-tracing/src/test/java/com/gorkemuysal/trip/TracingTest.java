package com.gorkemuysal.trip;

import com.gorkemuysal.trip.orchestrator.SagaStatus;
import com.gorkemuysal.trip.orchestrator.TripSagaRepository;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import({TestcontainersConfiguration.class, TracingTest.Spans.class})
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "management.opentelemetry.tracing.export.schedule-delay=100ms")
@DirtiesContext
class TracingTest {

    // Jaeger yerine: biten span'leri bellekte topla
    @TestConfiguration
    static class Spans {
        @Bean
        InMemorySpanExporter inMemorySpanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    @Autowired InMemorySpanExporter spans;
    @Autowired TripSagaRepository sagas;
    @LocalServerPort int port;

    @Test
    void oneTrip_oneTrace() throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/trips?userId=alice"))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        String tripId = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString()).body();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(sagas.findById(tripId).orElseThrow().getStatus()).isEqualTo(SagaStatus.COMPLETED));
        Thread.sleep(1000);   // son span'ler de dışarı aktarılsın

        Map<String, List<SpanData>> traces = tripTraces(spans.getFinishedSpanItems());
        traces.values().forEach(TracingTest::printTree);

        assertThat(traces).hasSize(1);   // bütün saga tek bir trace olmalı
    }

    // Span'leri trace'e göre grupla; sadece zamanlanmış görevden oluşan boş turları at
    static Map<String, List<SpanData>> tripTraces(List<SpanData> all) {
        Map<String, List<SpanData>> byTrace = all.stream().collect(Collectors.groupingBy(SpanData::getTraceId));
        byTrace.values().removeIf(list -> list.stream().allMatch(s -> s.getName().startsWith("task ")));
        System.out.println("\n=== " + byTrace.size() + " trace(s) for one trip");
        return byTrace;
    }

    // Bir trace'i ağaç olarak yazdır: her span, ebeveyninin altında içeri girintili
    static void printTree(List<SpanData> trace) {
        System.out.println("trace " + trace.getFirst().getTraceId().substring(0, 8));
        trace.stream()
                .filter(s -> trace.stream().noneMatch(p -> p.getSpanId().equals(s.getParentSpanId())))
                .sorted(Comparator.comparingLong(SpanData::getStartEpochNanos))
                .forEach(root -> print(root, trace, 1));
    }

    private static void print(SpanData span, List<SpanData> trace, int depth) {
        String group = span.getAttributes().get(AttributeKey.stringKey("messaging.kafka.consumer.group"));
        System.out.println("  ".repeat(depth) + span.getName() + (group == null ? "" : " [" + group + "]"));
        trace.stream()
                .filter(child -> child.getParentSpanId().equals(span.getSpanId()))
                .sorted(Comparator.comparingLong(SpanData::getStartEpochNanos))
                .forEach(child -> print(child, trace, depth + 1));
    }
}