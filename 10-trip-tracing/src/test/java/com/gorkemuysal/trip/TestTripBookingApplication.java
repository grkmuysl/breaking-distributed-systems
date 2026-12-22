package com.gorkemuysal.trip;

import org.springframework.boot.SpringApplication;

public class TestTripBookingApplication {

	public static void main(String[] args) {
		SpringApplication.from(TripBookingApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
