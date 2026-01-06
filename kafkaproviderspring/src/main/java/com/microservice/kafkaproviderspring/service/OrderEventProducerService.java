package com.microservice.kafkaproviderspring.service;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.lib.utils.librery.models.OrderCreatedEvent;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderEventProducerService {
	private final KafkaTemplate<String, CloudEvent> kafkaTemplate;
	private final ObjectMapper objectMapper;
	
	public void publish(OrderCreatedEvent eventDomain) {
	
		try {
			byte[] dataBytes = objectMapper.writeValueAsString(eventDomain).getBytes(StandardCharsets.UTF_8);
					
			CloudEvent ce = CloudEventBuilder.v1()
						.withId(UUID.randomUUID().toString())
						.withSource(URI.create("/order-service/api"))
						.withType("com.ecommerce.order.created.v1")
						.withTime(OffsetDateTime.now())
						.withData("application/json", dataBytes)
						.build();
			
			CompletableFuture<SendResult<String, CloudEvent>> future =
					kafkaTemplate.send("order-events", eventDomain.orderId(), ce);
				
			future.whenComplete((result, ex)->{
				if (ex==null) {
					log.info("Exito: offset: {}", result.getRecordMetadata().offset());
				}
			});
		   } catch (Exception e) {
	            // Error antes de enviar (ej: fallo al convertir a JSON).
	            throw new RuntimeException("Error interno", e);
	        }		
	}
}








