package com.gorkemuysal.checkout;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration
public class PspCircuitBreakerConfig {

    private static final Logger log = LoggerFactory.getLogger(PspCircuitBreakerConfig.class);

    @Bean
    CircuitBreaker pspCircuitBreaker(@Value("${psp.breaker.open-ms:10000}") long openMs) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .slidingWindowSize(10)                               // son 10 çağrıya bak
                .minimumNumberOfCalls(5)                             // en az 5 çağrı olmadan karar verme
                .failureRateThreshold(50)                            // yarısı başarısızsa devreyi aç
                .waitDurationInOpenState(Duration.ofMillis(openMs))  // açıkken bu kadar hiç arama
                .permittedNumberOfCallsInHalfOpenState(2)            // sonra 2 deneme çağrısına izin ver
                .build();
        CircuitBreaker breaker = CircuitBreaker.of("psp", config);
        breaker.getEventPublisher().onStateTransition(e ->
                log.warn("PSP circuit: {}", e.getStateTransition()));
        return breaker;
    }

    // Aynı anda en fazla bu kadar garson PSP'yi bekleyebilir; gerisi beklemeden reddedilir
    @Bean
    Bulkhead pspBulkhead(@Value("${psp.bulkhead.max-concurrent:20}") int maxConcurrent) {
        return Bulkhead.of("psp", BulkheadConfig.custom()
                .maxConcurrentCalls(maxConcurrent)
                .maxWaitDuration(Duration.ZERO)
                .build());
    }
}