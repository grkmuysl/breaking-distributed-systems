package com.gorkemuysal.outbox;

import com.gorkemuysal.outbox.service.RegistrationService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class KafkaFirstDualWriteTest {

    @Autowired @Qualifier("kafkaFirst") RegistrationService service;
    @Autowired UserRepository userRepository;
    @Autowired WelcomeEmailListener emailListener;
    @Autowired CrashSimulator crashSimulator;

    @AfterEach
    void resetCrash() {
        crashSimulator.crashBeforeDbWrite(false);   // context paylaşılıyor; bayrak açık kalmasın
    }

    @Test
    void crashBeforeDbWrite_emailSent_userMissing() {
        crashSimulator.crashBeforeDbWrite(true);

        assertThatThrownBy(() -> service.register("bob@example.com"))
                .hasMessageContaining("Simulated crash");

        // Kullanıcı yok (transaction rollback)...
        assertThat(userRepository.findByEmail("bob@example.com")).isEmpty();
        // ...ama hoş geldin e-postası gitti
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(emailListener.sentEmails()).contains("bob@example.com"));
    }
}