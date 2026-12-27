package com.gorkemuysal.food.order;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class KafkaTopics {

    @Bean
    NewTopic paymentCommands() {
        return TopicBuilder.name("payment.commands").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic paymentEvents() {
        return TopicBuilder.name("payment.events").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic restaurantCommands() {
        return TopicBuilder.name("restaurant.commands").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic restaurantEvents() {
        return TopicBuilder.name("restaurant.events").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic courierCommands() {
        return TopicBuilder.name("courier.commands").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic courierEvents() {
        return TopicBuilder.name("courier.events").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic orderEvents() {
        return TopicBuilder.name("order.events").partitions(3).replicas(1).build();
    }

    // Restoranın menü topic'i. Sahibi restoran; burada da tanımlıyoruz ki order tek başına başladığında
    // da var olsun. Ayarlar restorandakiyle aynı olmalı: sıkıştırılmış, ürün başına son mesaj kalır.
    @Bean
    NewTopic restaurantMenu() {
        return TopicBuilder.name("restaurant.menu").partitions(3).replicas(1).compact().build();
    }

}