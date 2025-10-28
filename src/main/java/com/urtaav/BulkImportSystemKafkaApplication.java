package com.urtaav;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.EnableCaching;

@SpringBootApplication
@EnableCaching
public class BulkImportSystemKafkaApplication {

	public static void main(String[] args) {
		SpringApplication.run(BulkImportSystemKafkaApplication.class, args);
	}

}
