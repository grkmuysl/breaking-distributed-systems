package com.gorkemuysal.trip.messaging;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.stereotype.Component;

// Her Kafka mesajı işlenirken log satırlarına sagaId'yi ekle.
// Mesajın key'i zaten tripId (outbox'taki aggregateId), yani saga'nın kimliği.
@Component
public class SagaIdLogging implements RecordInterceptor<Object, Object> {

    @Override
    public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
        MDC.put("sagaId", String.valueOf(record.key()));
        return record;
    }

    @Override
    public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
        MDC.remove("sagaId");
    }
}