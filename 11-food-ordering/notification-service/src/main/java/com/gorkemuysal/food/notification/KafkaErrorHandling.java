package com.gorkemuysal.food.notification;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

import java.time.Duration;

@Configuration
class KafkaErrorHandling {

    // Park yeri: işlenemeyen mesajlar buraya, kaynaktaki AYNI partition numarasına yazılır.
    // Bu yüzden partition sayısı kaynak topic'inkinden az olamaz.
    @Bean
    NewTopic orderEventsDlt() {
        return TopicBuilder.name("order.events-dlt").partitions(3).replicas(1).build();
    }

    // Boot bu bean'i bütün listener'lara bağlar.
    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<?, ?> template,
                                     @Value("${notification.retry.initial-interval:1s}") Duration initial,
                                     @Value("${notification.retry.max-interval:30s}") Duration max,
                                     @Value("${notification.retry.max-elapsed:5m}") Duration maxElapsed) {
        // Denemeler bitince mesajı DLT'ye yazar; hatanın sınıfı ve mesajı başlıklara eklenir
        DeadLetterPublishingRecoverer toDlt = new DeadLetterPublishingRecoverer(template);

        // Geçici hata: 1 sn, 2 sn, 4 sn ... en fazla 30 sn arayla, toplam 5 dakika boyunca dene
        ExponentialBackOff backOff = new ExponentialBackOff(initial.toMillis(), 2.0);
        backOff.setMaxInterval(max.toMillis());
        backOff.setMaxElapsedTime(maxElapsed.toMillis());

        DefaultErrorHandler handler = new DefaultErrorHandler(toDlt, backOff);
        // Kalıcı hata: hiç bekleme, doğrudan DLT
        handler.addNotRetryableExceptions(MalformedEventException.class);
        return handler;
    }
}