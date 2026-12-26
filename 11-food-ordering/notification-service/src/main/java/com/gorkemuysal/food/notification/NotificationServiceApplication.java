package com.gorkemuysal.food.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

// Ortak messaging modülündeki inbox'ı kullanmak için tarama kökü bir üst paket
@SpringBootApplication(scanBasePackages = "com.gorkemuysal.food")
@EntityScan("com.gorkemuysal.food")
@EnableJpaRepositories("com.gorkemuysal.food")
public class NotificationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}