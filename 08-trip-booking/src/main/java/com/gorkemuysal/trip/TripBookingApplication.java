package com.gorkemuysal.trip;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class TripBookingApplication {

	public static void main(String[] args) {
		SpringApplication.run(TripBookingApplication.class, args);
	}

}
