package com.microservice.kafkaproviderspring;

import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;

@SpringBootApplication
public class KafkaproviderspringApplication {

	public static void main(String[] args) {
		SpringApplication.run(KafkaproviderspringApplication.class, args);
	}
	
	/*@Bean
	CommandLineRunner init(KafkaTemplate<String, String> kafkaTemplate) {
		return args->{kafkaTemplate.send("Topic5", "helooo desde spring");
		};
	}
*/
}
