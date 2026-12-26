package com.gorkemuysal.food.restaurant;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class KafkaTopics {

    @Bean
    NewTopic restaurantCommands() {
        return TopicBuilder.name("restaurant.commands").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic restaurantEvents() {
        return TopicBuilder.name("restaurant.events").partitions(3).replicas(1).build();
    }
}