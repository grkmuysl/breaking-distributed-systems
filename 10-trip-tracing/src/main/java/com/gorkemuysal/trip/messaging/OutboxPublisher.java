package com.gorkemuysal.trip.messaging;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.concurrent.TimeUnit;

// P5'teki polling publisher
@Component
public class OutboxPublisher {

    private final OutboxEventRepository outbox;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Tracer tracer;
    private final Propagator propagator;

    public OutboxPublisher(OutboxEventRepository outbox, KafkaTemplate<String, String> kafkaTemplate,
                           Tracer tracer, Propagator propagator) {
        this.outbox = outbox;
        this.kafkaTemplate = kafkaTemplate;
        this.tracer = tracer;
        this.propagator = propagator;
    }

    @Scheduled(fixedDelayString = "${outbox.publisher.delay-ms:500}")
    @Transactional
    public void publishPending() throws Exception {
        for (OutboxEvent event : outbox.lockNextBatch(100)) {
            Span span = continueTrace(event);
            try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
                kafkaTemplate.send(event.getTopic(), event.getAggregateId(), event.getPayload())
                        .get(5, TimeUnit.SECONDS);
            } finally {
                span.end();
            }
            event.markPublished();
        }
    }

    // Olayı yazan isteğin trace'ine geri dön: yeni span onun çocuğu olsun
    private Span continueTrace(OutboxEvent event) {
        if (event.getTraceparent() == null) {
            return tracer.nextSpan().name("outbox publish").start();
        }
        return propagator.extract(Map.of("traceparent", event.getTraceparent()), Map::get)
                .name("outbox publish")
                .start();
    }
}