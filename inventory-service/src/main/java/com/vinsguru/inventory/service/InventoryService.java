package com.vinsguru.inventory.service;

import com.vinsguru.dto.*;
import com.vinsguru.enums.InventoryStatus;
import com.vinsguru.enums.PaymentStatus;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Sinks;

import javax.annotation.PostConstruct;
import java.util.HashMap;
import java.util.Map;

@Service
public class InventoryService {

    private Map<Integer, Integer> productInventoryMap;

    private Sinks.Many<InventoryResponseDTO> inventorySink;

    @PostConstruct
    private void init(){
        this.productInventoryMap = new HashMap<>();
        this.productInventoryMap.put(1, 5);
        this.productInventoryMap.put(2, 5);
        this.productInventoryMap.put(3, 5);
    }

    public void setInventorySink(Sinks.Many<InventoryResponseDTO> inventorySink) {
        this.inventorySink = inventorySink;
    }

    // Process payment events for choreography
    public void processPaymentEvent(PaymentResponseDTO paymentResponse) {
        // Only process if payment was approved
        if (PaymentStatus.PAYMENT_APPROVED.equals(paymentResponse.getStatus())) {
            System.out.println("Inventory Service: Processing approved payment for order " + 
                             paymentResponse.getOrderId());
            
            // We need to extract productId from somewhere - let's assume it's in the event
            // In real implementation, you might need to fetch order details or include productId in payment event
            InventoryRequestDTO inventoryRequest = new InventoryRequestDTO();
            inventoryRequest.setOrderId(paymentResponse.getOrderId());
            inventoryRequest.setUserId(paymentResponse.getUserId());
            inventoryRequest.setProductId(1); // TODO: Get actual product ID from order/payment context
            
            InventoryResponseDTO response = this.deductInventory(inventoryRequest);
            
            // Publish inventory result event
            this.inventorySink.tryEmitNext(response);
            
            if (InventoryStatus.AVAILABLE.equals(response.getStatus())) {
                System.out.println("Inventory deducted successfully for order: " + 
                                 paymentResponse.getOrderId());
            } else {
                System.out.println("Inventory not available for order: " + 
                                 paymentResponse.getOrderId() + ". Compensation needed.");
            }
        }
    }

    public InventoryResponseDTO deductInventory(final InventoryRequestDTO requestDTO){
        int quantity = this.productInventoryMap.getOrDefault(requestDTO.getProductId(), 0);
        InventoryResponseDTO responseDTO = new InventoryResponseDTO();
        responseDTO.setOrderId(requestDTO.getOrderId());
        responseDTO.setUserId(requestDTO.getUserId());
        responseDTO.setProductId(requestDTO.getProductId());
        responseDTO.setStatus(InventoryStatus.UNAVAILABLE);
        if(quantity > 0){
            responseDTO.setStatus(InventoryStatus.AVAILABLE);
            this.productInventoryMap.put(requestDTO.getProductId(), quantity - 1);
        }
        return responseDTO;
    }

    public void addInventory(final InventoryRequestDTO requestDTO){
        this.productInventoryMap
                .computeIfPresent(requestDTO.getProductId(), (k, v) -> v + 1);
        System.out.println("Inventory compensated for order: " + requestDTO.getOrderId() + 
                         ", product: " + requestDTO.getProductId());
    }

}
