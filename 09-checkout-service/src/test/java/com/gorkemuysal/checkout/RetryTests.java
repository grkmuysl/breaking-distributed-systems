package com.gorkemuysal.checkout;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

class RetryTests {

    static FakePsp psp = start();

    @DynamicPropertySource
    static void pspUrl(DynamicPropertyRegistry registry) {
        registry.add("psp.url", psp::url);
    }

    @AfterAll
    static void stopPsp() { psp.close(); }

    @Nested
    @Import(TestcontainersConfiguration.class)
    @SpringBootTest(properties = {"psp.timeout-ms=1000", "psp.max-attempts=3", "psp.idempotency-key=false"})
    class WithoutIdempotencyKey {

        @Autowired PspClient client;

        @Test
        void lostResponse_customerChargedTwice() {
            psp.loseNextResponses(1);                     // ilk ödeme alınır ama yanıtı gelmez

            String result = client.charge("order-alice", 100);

            System.out.println("without key: client got " + result + ", PSP charged alice " + psp.chargesFor("order-alice") + " times");
            assertThat(result).contains("PAID");
            assertThat(psp.chargesFor("order-alice")).isEqualTo(2);   // müşteri iki kez ödedi
        }
    }

    @Nested
    @Import(TestcontainersConfiguration.class)
    @SpringBootTest(properties = {"psp.timeout-ms=1000", "psp.max-attempts=3", "psp.idempotency-key=true"})
    class WithIdempotencyKey {

        @Autowired PspClient client;

        @Test
        void lostResponse_customerChargedOnce() {
            psp.loseNextResponses(1);

            String result = client.charge("order-bob", 100);

            System.out.println("with key: client got " + result + ", PSP charged bob " + psp.chargesFor("order-bob") + " times");
            assertThat(result).contains("PAID");
            assertThat(psp.chargesFor("order-bob")).isEqualTo(1);
        }
    }

    private static FakePsp start() {
        try {
            return new FakePsp();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}