package com.gorkemuysal.outbox;

import com.gorkemuysal.outbox.service.RegistrationService;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = {
        // Mesaj tamponda 5 sn beklesin: "kaydedildi ama henüz gönderilmedi" penceresini genişletiyoruz
        "spring.kafka.producer.properties.linger.ms=5000",
        // Gönderilemeyen mesaj 2 dakika yerine 10 sn içinde hata versin
        "spring.kafka.producer.properties.request.timeout.ms=2000",
        "spring.kafka.producer.properties.delivery.timeout.ms=10000"
})
@DirtiesContext   // Kafka'yı öldürüyoruz; bu context'i başka test kullanmasın
class DbFirstDualWriteTest {

    @Autowired @Qualifier("dbFirst") RegistrationService service;
    @Autowired UserRepository userRepository;
    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired KafkaContainer kafka;

    @Test
    void kafkaDiesAfterCommit_userSaved_eventLost() {
        // 1. Producer Kafka'ya bağlansın (gerçek uygulamada producer hep "sıcak"tır)
        kafkaTemplate.send(KafkaTopics.USER_REGISTERED, "warmup");
        kafkaTemplate.flush();

        // 2. Başarısız gönderimleri say
        AtomicInteger failedSends = new AtomicInteger();
        kafkaTemplate.setProducerListener(new ProducerListener<>() {
            @Override
            public void onError(ProducerRecord<String, String> record, RecordMetadata metadata, Exception exception) {
                failedSends.incrementAndGet();
            }
        });

        // 3. Kaydol: transaction commit oldu, olay henüz producer'ın tamponunda
        long start = System.currentTimeMillis();
        User user = service.register("alice@example.com");
        System.out.println("register() returned in " + (System.currentTimeMillis() - start) + " ms");

        // 4. Kafka ölür
        kafka.stop();

        // Kullanıcı DB'de...
        assertThat(userRepository.findById(user.getId())).isPresent();
        // ...ama olay asla gönderilemedi
        await().atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> assertThat(failedSends.get()).isEqualTo(1));
    }
}