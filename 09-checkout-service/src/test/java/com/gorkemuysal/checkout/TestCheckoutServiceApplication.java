package com.gorkemuysal.checkout;

import org.springframework.boot.SpringApplication;

public class TestCheckoutServiceApplication {

	public static void main(String[] args) {
		SpringApplication.from(CheckoutServiceApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
