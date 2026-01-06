package com.microservice.kafkaproviderspring.controller;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.lib.utils.librery.models.OrderCreatedEvent;
import com.microservice.kafkaproviderspring.service.OrderEventProducerService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

	private final OrderEventProducerService orderEventProducerService;

	 @PostMapping
	    public ResponseEntity<String> placeOrder(@RequestBody OrderRequest request) {
	        log.info("Recibida solicitud de orden para cliente: {}", request.customerId());

	        // Construimos el evento llenando los datos automáticos (ID y Fecha)
	        OrderCreatedEvent event = new OrderCreatedEvent(
	                UUID.randomUUID().toString(), // Generamos ID único
	                request.customerId(),
	                request.amount(),
	                Instant.now() // Fecha actual
	        );

	        // Llamamos al servicio
	        orderEventProducerService.publish(event);

	        return ResponseEntity.accepted().body("Orden recibida y procesando: " + event.orderId());
	    }

	    // DTO interno para recibir solo los datos necesarios del JSON
	    public record OrderRequest(String customerId, BigDecimal amount) {}

}
