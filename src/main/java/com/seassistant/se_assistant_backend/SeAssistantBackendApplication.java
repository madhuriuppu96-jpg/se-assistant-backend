package com.seassistant.se_assistant_backend;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class SeAssistantBackendApplication {

	public static void main(String[] args) {
		SpringApplication.run(SeAssistantBackendApplication.class, args);
	}

}
