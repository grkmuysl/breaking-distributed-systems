package com.gorkemuysal.outbox;

import org.springframework.boot.SpringApplication;

public class TestOutboxRegistrationApplication {

	public static void main(String[] args) {
		SpringApplication.from(OutboxRegistrationApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
