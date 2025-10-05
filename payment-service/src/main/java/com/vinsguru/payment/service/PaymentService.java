package com.vinsguru.payment.service;

import com.vinsguru.dto.*;
import com.vinsguru.enums.PaymentStatus;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Sinks;

import javax.annotation.PostConstruct;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

@Service
public class PaymentService {

    private Map<Integer, Double> userBalanceMap;

    @Autowired
    private Sinks.Many<PaymentResponseDTO> paymentSink;

    @PostConstruct
    private void init(){
        this.userBalanceMap = new HashMap<>();
        this.userBalanceMap.put(1, 1000d);
        this.userBalanceMap.put(2, 1000d);
        this.userBalanceMap.put(3, 1000d);
    }

    // Choreography: Listen to Order Created Events
    @Bean
    public Consumer<OrchestratorRequestDTO> orderConsumer() {
        return orderRequest -> {
            System.out.println("Payment Service: Processing order " + orderRequest.getOrderId());
            
            PaymentRequestDTO paymentRequest = new PaymentRequestDTO();
            paymentRequest.setUserId(orderRequest.getUserId());
            paymentRequest.setOrderId(orderRequest.getOrderId());
            paymentRequest.setAmount(orderRequest.getAmount());
            
            PaymentResponseDTO response = this.debit(paymentRequest);
            
            // Publish payment result event
            this.paymentSink.tryEmitNext(response);
            
            if (PaymentStatus.PAYMENT_APPROVED.equals(response.getStatus())) {
                System.out.println("Payment approved for order: " + orderRequest.getOrderId() + 
                                 ", amount: $" + orderRequest.getAmount());
            } else {
                System.out.println("Payment rejected for order: " + orderRequest.getOrderId() + 
                                 ", insufficient funds. Required: $" + orderRequest.getAmount());
            }
        };
    }

    public PaymentResponseDTO debit(final PaymentRequestDTO requestDTO){
        double balance = this.userBalanceMap.getOrDefault(requestDTO.getUserId(), 0d);
        PaymentResponseDTO responseDTO = new PaymentResponseDTO();
        responseDTO.setAmount(requestDTO.getAmount());
        responseDTO.setUserId(requestDTO.getUserId());
        responseDTO.setOrderId(requestDTO.getOrderId());
        responseDTO.setStatus(PaymentStatus.PAYMENT_REJECTED);
        if(balance >= requestDTO.getAmount()){
            responseDTO.setStatus(PaymentStatus.PAYMENT_APPROVED);
            this.userBalanceMap.put(requestDTO.getUserId(), balance - requestDTO.getAmount());
        }
        return responseDTO;
    }

    public void credit(final PaymentRequestDTO requestDTO){
        this.userBalanceMap.computeIfPresent(requestDTO.getUserId(), (k, v) -> v + requestDTO.getAmount());
        System.out.println("Payment compensated for order: " + requestDTO.getOrderId() + 
                         ", amount: $" + requestDTO.getAmount());
    }

}
