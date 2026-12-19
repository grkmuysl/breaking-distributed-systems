package com.gorkemuysal.outbox;

import com.gorkemuysal.outbox.outbox.OutboxPublisher;
import com.gorkemuysal.outbox.service.RegistrationService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "outbox.publisher.initial-delay-ms=3600000") // zamanlayıcı devre dışı; publisher'ları biz çalıştıracağız
@DirtiesContext
class TwoPublishersTest {

    static final int USERS = 50;

    @Autowired @Qualifier("outbox") RegistrationService service;
    @Autowired OutboxPublisher publisher;
    @Autowired WelcomeEmailListener emailListener;

    @Test
    void twoPublishersRunningAtOnce_eachEventPublishedOnce() throws Exception {
        for (int i = 0; i < USERS; i++) {
            service.register("user" + i + "@example.com");
        }

        // İki uygulama instance'ı gibi: iki publisher aynı anda başlasın
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<?> a = pool.submit(() -> { start.await(); publisher.publishPending(); return null; });
            Future<?> b = pool.submit(() -> { start.await(); publisher.publishPending(); return null; });
            start.countDown();
            a.get();
            b.get();
        }

        await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(emailListener.sentEmails()).hasSizeGreaterThanOrEqualTo(USERS));

        Map<String, Long> perUser = emailListener.sentEmails().stream()
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        long duplicated = perUser.values().stream().filter(c -> c > 1).count();
        System.out.println("emails sent: " + emailListener.sentEmails().size()
                + ", users: " + perUser.size() + ", users with duplicates: " + duplicated);

        assertThat(perUser).hasSize(USERS);
        assertThat(duplicated).isZero();
    }
}