package com.gorkemuysal.loyalty;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopics {

    public static final String ORDER_PAID = "order-paid";
    public static final String ORDER_PAID_DLT = ORDER_PAID + "-dlt";

    @Bean
    NewTopic orderPaidTopic() {
        return TopicBuilder.name(ORDER_PAID).partitions(1).replicas(1).build();
    }

    // Dead letter topic: işlenemeyen mesajlar buraya. Partition sayısı ana topic ile aynı olmalı.
    @Bean
    NewTopic orderPaidDltTopic() {
        return TopicBuilder.name(ORDER_PAID_DLT).partitions(1).replicas(1).build();
    }
}