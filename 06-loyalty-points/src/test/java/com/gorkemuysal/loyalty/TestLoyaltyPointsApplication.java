package com.gorkemuysal.loyalty;

import org.springframework.boot.SpringApplication;

public class TestLoyaltyPointsApplication {

	public static void main(String[] args) {
		SpringApplication.from(LoyaltyPointsApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
