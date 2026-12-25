package com.gorkemuysal.food.payment;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;

@TestConfiguration(proxyBeanMethods = false)
class TestcontainersConfiguration {

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgresContainer() {
        return new PostgreSQLContainer(DockerImageName.parse("postgres:17"));
    }

    @Bean
    @ServiceConnection
    KafkaContainer kafkaContainer() {
        return new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.3.0"));
    }

    @Bean(destroyMethod = "stop")
    FakeBank fakeBank() throws IOException {
        return new FakeBank();
    }

    // Uygulamaya sahte bankanın adresini ver
    @Bean
    DynamicPropertyRegistrar bankUrl(FakeBank bank) {
        return registry -> registry.add("bank.url", bank::url);
    }
}