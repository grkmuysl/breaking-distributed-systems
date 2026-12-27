package com.gorkemuysal.food.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

// Varsayılan tarama yalnızca bu sınıfın paketidir (…food.payment).
// Ortak messaging modülü …food.messaging'de olduğu için tarama kökünü bir üst pakete çekiyoruz.
@SpringBootApplication(scanBasePackages = "com.gorkemuysal.food")
@EntityScan("com.gorkemuysal.food")
@EnableJpaRepositories("com.gorkemuysal.food")
@EnableScheduling
public class PaymentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}