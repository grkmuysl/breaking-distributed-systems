package com.gorkemuysal.outbox;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class OutboxRegistrationApplication {

	public static void main(String[] args) {
		SpringApplication.run(OutboxRegistrationApplication.class, args);
	}

}
