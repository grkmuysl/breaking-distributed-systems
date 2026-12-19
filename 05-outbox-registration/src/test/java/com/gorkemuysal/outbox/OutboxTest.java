package com.gorkemuysal.outbox;

import com.gorkemuysal.outbox.outbox.OutboxEvent;
import com.gorkemuysal.outbox.outbox.OutboxEventRepository;
import com.gorkemuysal.outbox.service.RegistrationService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.delay-ms=200")
@DirtiesContext
class OutboxTest {

    @Autowired @Qualifier("outbox") RegistrationService service;
    @Autowired UserRepository userRepository;
    @Autowired OutboxEventRepository outboxEventRepository;
    @Autowired WelcomeEmailListener emailListener;
    @Autowired KafkaContainer kafka;
    @Autowired CrashSimulator crashSimulator;

    @Test
    void userAndEventAreSavedTogether_thenPublished() {
        User user = service.register("carol@example.com");

        assertThat(userRepository.findById(user.getId())).isPresent();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(emailListener.sentEmails()).contains("carol@example.com");
            assertThat(eventOf(user).getPublishedAt()).isNotNull();
        });
    }

    @Test
    void kafkaDown_registrationStillWorks_eventPublishedWhenKafkaReturns() throws Exception {
        var docker = DockerClientFactory.instance().client();
        docker.pauseContainerCmd(kafka.getContainerId()).exec();   // Kafka'yı dondur
        try {
            long start = System.currentTimeMillis();
            User user = service.register("dave@example.com");
            System.out.println("register() with Kafka down took " + (System.currentTimeMillis() - start) + " ms");

            // Kayıt Kafka'dan bağımsız: kullanıcı var, olay tabloda bekliyor
            assertThat(userRepository.findById(user.getId())).isPresent();
            Thread.sleep(3000);   // publisher bu sürede birkaç kez denesin
            assertThat(eventOf(user).getPublishedAt()).isNull();
            assertThat(emailListener.sentEmails()).doesNotContain("dave@example.com");
        } finally {
            docker.unpauseContainerCmd(kafka.getContainerId()).exec();   // Kafka geri geldi
        }

        // Hiçbir şey yapmadan: publisher bekleyen olayı kendisi gönderir
        await().atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> assertThat(emailListener.sentEmails()).contains("dave@example.com"));
    }

    @Test
    void publisherCrashesAfterSend_eventPublishedTwice() {
        // Önceki testlerden bekleyen olay kalmasın (tek seferlik çökme onlara denk gelmesin)
        await().atMost(Duration.ofSeconds(60))
                .until(() -> outboxEventRepository.findTop100ByPublishedAtIsNullOrderByIdAsc().isEmpty());

        crashSimulator.crashAfterSendOnce();
        User user = service.register("erin@example.com");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(eventOf(user).getPublishedAt()).isNotNull();                                  // sonunda işaretlendi
            assertThat(emailListener.sentEmails()).filteredOn("erin@example.com"::equals).hasSize(2); // ama iki kez gitti
        });
    }

    private OutboxEvent eventOf(User user) {
        return outboxEventRepository.findAll().stream()
                .filter(e -> e.getAggregateId().equals(user.getId().toString()))
                .findFirst().orElseThrow();
    }
}