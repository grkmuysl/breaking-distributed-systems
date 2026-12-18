package com.gorkemuysal.transfer;

import org.springframework.boot.SpringApplication;

public class TestTransferDeadlockApplication {

	public static void main(String[] args) {
		SpringApplication.from(TransferDeadlockApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
