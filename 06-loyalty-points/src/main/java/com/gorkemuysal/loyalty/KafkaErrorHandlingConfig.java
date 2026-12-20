package com.gorkemuysal.loyalty;

import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

// Listener exception fırlatınca ne olacak? loyalty.kafka.error-handling=spring-default | retry-forever | dlt
// Spring Boot, tanımlı CommonErrorHandler bean'ini @KafkaListener container'larına otomatik bağlar.
@Configuration
public class KafkaErrorHandlingConfig {

    // Naif "hiçbir mesajı kaybetme" ayarı: başarana kadar dene
    @Bean
    @ConditionalOnProperty(name = "loyalty.kafka.error-handling", havingValue = "retry-forever")
    DefaultErrorHandler retryForeverErrorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(200, FixedBackOff.UNLIMITED_ATTEMPTS));
    }

    // Sınırlı retry + dead letter topic
    @Bean
    @ConditionalOnProperty(name = "loyalty.kafka.error-handling", havingValue = "dlt", matchIfMissing = true)
    DefaultErrorHandler deadLetterErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> new TopicPartition(KafkaTopics.ORDER_PAID_DLT, record.partition()));
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(500, 3));   // 1 deneme + 3 retry
        handler.addNotRetryableExceptions(MalformedEventException.class);   // bozuk mesajı tekrar denemenin anlamı yok
        return handler;
    }

    // spring-default: bean yok → Spring Kafka'nın varsayılanı (10 deneme, sonra log + atla)
}