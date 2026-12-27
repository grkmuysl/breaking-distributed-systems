package com.gorkemuysal.food.courier;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

// Varsayılan tarama yalnızca bu sınıfın paketidir (…food.courier).
// Ortak messaging modülü …food.messaging'de olduğu için tarama kökünü bir üst pakete çekiyoruz.
@SpringBootApplication(scanBasePackages = "com.gorkemuysal.food")
@EntityScan("com.gorkemuysal.food")
@EnableJpaRepositories("com.gorkemuysal.food")
@EnableScheduling   // OutboxRelay ve (ileride) kurye arama işi zamanlanmış çalışıyor
public class CourierServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(CourierServiceApplication.class, args);
    }
}