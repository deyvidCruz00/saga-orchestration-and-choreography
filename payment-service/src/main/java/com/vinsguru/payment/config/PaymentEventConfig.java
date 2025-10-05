package com.vinsguru.payment.config;

import com.vinsguru.dto.PaymentResponseDTO;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.function.Supplier;

@Configuration
public class PaymentEventConfig {

    @Bean
    public Sinks.Many<PaymentResponseDTO> paymentSink() {
        return Sinks.many().multicast().onBackpressureBuffer();
    }

    @Bean
    public Supplier<Flux<PaymentResponseDTO>> supplier() {
        return () -> paymentSink().asFlux();
    }

}