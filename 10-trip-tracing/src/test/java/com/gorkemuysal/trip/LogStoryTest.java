package com.gorkemuysal.trip;

import com.gorkemuysal.trip.orchestrator.SagaStatus;
import com.gorkemuysal.trip.orchestrator.TripSagaRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "saga.timeout-ms=2000")
@ExtendWith(OutputCaptureExtension.class)
@DirtiesContext
class LogStoryTest {

    @Autowired TripSagaRepository sagas;
    @Autowired KafkaListenerEndpointRegistry listeners;
    @LocalServerPort int port;

    @Test
    void wholeSagaStory_inOneSearch(CapturedOutput output) throws Exception {
        listeners.getListenerContainer("hotel").stop();     // otel susuyor: timeout ve telafi olacak
        String alice = book("alice");
        String bob = book("bob");                           // loglar karışsın diye ikinci bir seyahat

        await().atMost(Duration.ofSeconds(20)).until(() -> status(alice) == SagaStatus.COMPENSATING);
        listeners.getListenerContainer("hotel").start();
        await().atMost(Duration.ofSeconds(20)).until(() -> status(alice) == SagaStatus.FAILED);
        Thread.sleep(500);

        List<String> ourLogs = output.getOut().lines().filter(l -> l.contains("[orchestrator]") || l.contains("] → ")).toList();
        String traceId = traceIdOf(ourLogs.stream().filter(l -> l.contains("trip started") && l.contains(alice)).findFirst().orElseThrow());

        List<String> byTrace = ourLogs.stream().filter(l -> l.contains(traceId)).toList();
        List<String> bySaga = ourLogs.stream().filter(l -> l.contains(alice)).toList();

        System.out.println("\n=== search by traceId " + traceId.substring(0, 8) + ": " + byTrace.size() + " lines");
        byTrace.forEach(l -> System.out.println("  " + shorten(l)));
        System.out.println("\n=== search by sagaId " + alice.substring(0, 8) + ": " + bySaga.size() + " lines");
        bySaga.forEach(l -> System.out.println("  " + shorten(l)));

        assertThat(bySaga).anyMatch(l -> l.contains("did not answer"));    // timeout da hikâyede
        assertThat(byTrace).noneMatch(l -> l.contains("did not answer"));  // ama o trace'te değil
        assertThat(bySaga).noneMatch(l -> l.contains(bob));                // bob karışmadı
    }

    private SagaStatus status(String id) {
        return sagas.findById(id).orElseThrow().getStatus();
    }

    private String book(String userId) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/trips?userId=" + userId))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString()).body();
    }

    // "[<traceId> <sagaId>]" kısmından traceId'yi al
    private static String traceIdOf(String line) {
        Matcher m = Pattern.compile("\\[([0-9a-f]{32}) ").matcher(line);
        assertThat(m.find()).isTrue();
        return m.group(1);
    }

    // Okunabilsin diye: saat + [traceId'nin başı sagaId'nin başı] + mesaj
    private static String shorten(String line) {
        Matcher m = Pattern.compile("T(\\d\\d:\\d\\d:\\d\\d\\.\\d+).*\\[([0-9a-f]*) ([0-9a-f-]*)\\] .*?: (.*)").matcher(line);
        if (!m.find()) return line;
        String trace = m.group(2).isEmpty() ? "--------" : m.group(2).substring(0, 8);
        String saga = m.group(3).isEmpty() ? "--------" : m.group(3).substring(0, 8);
        return m.group(1) + " [" + trace + " " + saga + "] " + m.group(4);
    }
}