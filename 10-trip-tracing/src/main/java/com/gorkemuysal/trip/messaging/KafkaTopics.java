package com.gorkemuysal.trip.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopics {

    public static final String TRIP_COMMANDS = "trip-commands";   // orkestratör → servisler

    public static final String TRIP_REPLIES = "trip-replies";     // servisler → orkestratör

    @Bean
    NewTopic tripCommandsTopic() {
        return TopicBuilder.name(TRIP_COMMANDS).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic tripRepliesTopic() {
        return TopicBuilder.name(TRIP_REPLIES).partitions(3).replicas(1).build();
    }
}