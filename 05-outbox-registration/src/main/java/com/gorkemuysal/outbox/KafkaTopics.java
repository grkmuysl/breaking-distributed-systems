package com.gorkemuysal.outbox;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopics {

    public static final String USER_REGISTERED = "user-registered";

    @Bean
    NewTopic userRegistered() {
        return TopicBuilder.name(USER_REGISTERED).partitions(1).replicas(1).build();
    }
}