package com.gorkemuysal.food.courier;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class KafkaTopics {

    @Bean
    NewTopic courierCommands() {
        return TopicBuilder.name("courier.commands").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic courierEvents() {
        return TopicBuilder.name("courier.events").partitions(3).replicas(1).build();
    }
}