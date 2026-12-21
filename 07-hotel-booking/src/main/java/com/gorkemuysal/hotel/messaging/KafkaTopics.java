package com.gorkemuysal.hotel.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopics {

    public static final String BOOKING_EVENTS = "booking-events";

    // key = bookingId: aynı rezervasyonun olayları aynı partition'da, sırayla (P3)
    @Bean
    NewTopic bookingEventsTopic() {
        return TopicBuilder.name(BOOKING_EVENTS).partitions(3).replicas(1).build();
    }
}