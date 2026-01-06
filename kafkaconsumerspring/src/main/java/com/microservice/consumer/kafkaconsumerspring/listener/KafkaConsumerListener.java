package com.microservice.consumer.kafkaconsumerspring.listener;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.lib.utils.librery.models.OrderCreatedEvent;

import io.cloudevents.CloudEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaConsumerListener {

	/*private Logger LOGGER = LoggerFactory.getLogger(KafkaConsumerListener.class);
	
	@KafkaListener(topics = {"Topic5"}, groupId="my-group-id")
	public void listener(String message) {
		LOGGER.info("Mensaje recibido, "+ message);
	}*/
	
	private final ObjectMapper objectMapper;

	
	@KafkaListener(topics="order-events", groupId="shipping.group.prod")
	public void onOrderCreated(CloudEvent cloudEvent) {
		log.info("Recibido evento. ID: {}, Source: {}", cloudEvent.getId(), cloudEvent.getSource());
		if (!"com.ecommerce.order.created.v1".equals(cloudEvent.getType())) {
			 log.warn("Tipo de evento no soportado: {}", cloudEvent.getType());
			return;
		}
		try {
			  OrderCreatedEvent event = objectMapper.readValue(
		                cloudEvent.getData().toBytes(), 
		                OrderCreatedEvent.class
		            );
			  log.info("este es el dato que llega {}", event.toString());
		}catch (Exception e) {
            log.error("Error procesando evento", e);

            throw new RuntimeException(e);
        }
	}

}
