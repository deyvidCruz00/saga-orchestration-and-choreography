package com.vinsguru.inventory.config;

import com.vinsguru.dto.InventoryResponseDTO;
import com.vinsguru.dto.PaymentResponseDTO;
import com.vinsguru.inventory.service.InventoryService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.function.Consumer;
import java.util.function.Supplier;

@Configuration
public class InventoryEventConfig {

    @Autowired
    private InventoryService inventoryService;

    @Bean
    public Sinks.Many<InventoryResponseDTO> inventorySink() {
        Sinks.Many<InventoryResponseDTO> sink = Sinks.many().multicast().onBackpressureBuffer();
        inventoryService.setInventorySink(sink);
        return sink;
    }

    @Bean
    public Supplier<Flux<InventoryResponseDTO>> supplier() {
        return () -> inventorySink().asFlux();
    }

    @Bean
    public Consumer<PaymentResponseDTO> paymentConsumer() {
        return paymentResponse -> {
            inventoryService.processPaymentEvent(paymentResponse);
        };
    }

}