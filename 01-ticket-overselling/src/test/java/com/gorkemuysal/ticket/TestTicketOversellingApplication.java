package com.gorkemuysal.ticket;

import org.springframework.boot.SpringApplication;

public class TestTicketOversellingApplication {

	public static void main(String[] args) {
		SpringApplication.from(TicketOversellingApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
