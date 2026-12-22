package com.gorkemuysal.checkout;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

class RetryStormTests {

    static final int CLIENTS = 50;
    static FakePsp psp = start();

    @DynamicPropertySource
    static void pspUrl(DynamicPropertyRegistry registry) {
        registry.add("psp.url", psp::url);
    }

    @AfterAll
    static void stopPsp() { psp.close(); }

    @Nested
    @Import(TestcontainersConfiguration.class)
    @SpringBootTest(properties = {"psp.timeout-ms=500", "psp.max-attempts=10", "psp.backoff-ms=100", "psp.backoff=fixed"})
    class FixedInterval {
        @Autowired PspClient client;

        @Test
        void measure() throws Exception { storm(client, "fixed"); }
    }

    @Nested
    @Import(TestcontainersConfiguration.class)
    @SpringBootTest(properties = {"psp.timeout-ms=500", "psp.max-attempts=10", "psp.backoff-ms=100", "psp.backoff=exponential-jitter"})
    class ExponentialBackoffWithJitter {
        @Autowired PspClient client;

        @Test
        void measure() throws Exception { storm(client, "backoff+jitter"); }
    }

    // PSP aynı anda en fazla 10 ödeme işleyebiliyor (her biri 300 ms); 50 müşteri aynı anda geliyor
    static void storm(PspClient client, String name) throws Exception {
        psp.resetStats();
        psp.capacity(10);
        psp.respondAfter(300);
        long start = System.currentTimeMillis();

        List<Future<?>> customers = new ArrayList<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < CLIENTS; i++) {
                String orderId = name + "-" + i;
                customers.add(pool.submit(() -> client.charge(orderId, 100)));
            }
        }
        long succeeded = customers.stream().filter(f -> f.state() == Future.State.SUCCESS).count();
        long done = System.currentTimeMillis() - start;

        List<Long> arrivals = psp.arrivals();
        System.out.printf(Locale.ROOT, "%n=== %s: %d requests for %d payments, %d rejected as overloaded, %d/%d paid, all done in %d ms%n",
                name, arrivals.size(), CLIENTS, psp.rejected(), succeeded, CLIENTS, done);
        printHistogram(arrivals, start);
    }

    // Her 250 ms'de PSP'ye kaç istek geldi?
    static void printHistogram(List<Long> arrivals, long start) {
        int[] buckets = new int[24];
        for (long t : arrivals) {
            int b = (int) ((t - start) / 250);
            if (b < buckets.length) buckets[b]++;
        }
        for (int i = 0; i < buckets.length; i++) {
            if (buckets[i] > 0) {
                System.out.printf(Locale.ROOT, "%5.2fs %-50s %d%n", i * 0.25, "#".repeat(buckets[i]), buckets[i]);
            }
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