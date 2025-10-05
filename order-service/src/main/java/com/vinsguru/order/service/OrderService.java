package com.vinsguru.order.service;

import com.vinsguru.dto.*;
import com.vinsguru.enums.OrderStatus;
import com.vinsguru.enums.PaymentStatus;
import com.vinsguru.enums.InventoryStatus;
import com.vinsguru.order.entity.PurchaseOrder;
import com.vinsguru.order.repository.PurchaseOrderRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

@Service
public class OrderService {

    // product price map
    private static final Map<Integer, Double> PRODUCT_PRICE =  Map.of(
            1, 100d,
            2, 200d,
            3, 300d
    );

    @Autowired
    private PurchaseOrderRepository purchaseOrderRepository;

    @Autowired
    private Sinks.Many<OrchestratorRequestDTO> sink;

    public Mono<PurchaseOrder> createOrder(OrderRequestDTO orderRequestDTO){
        return this.purchaseOrderRepository.save(this.dtoToEntity(orderRequestDTO))
                .doOnNext(e -> orderRequestDTO.setOrderId(e.getId()))
                .doOnNext(e -> this.emitOrderCreatedEvent(orderRequestDTO));
    }

    public Flux<OrderResponseDTO> getAll() {
        return this.purchaseOrderRepository.findAll()
                .map(this::entityToDto);
    }

    // Choreography: Handle Payment Response
    @Bean
    public Consumer<PaymentResponseDTO> paymentConsumer() {
        return paymentResponse -> {
            if (PaymentStatus.PAYMENT_APPROVED.equals(paymentResponse.getStatus())) {
                this.updateOrderStatus(paymentResponse.getOrderId(), OrderStatus.ORDER_PAYMENT_APPROVED);
                // Continue to inventory check - this is where choreography shines
                System.out.println("Payment approved for order: " + paymentResponse.getOrderId() + 
                                 ". Inventory service will automatically pick this up.");
            } else {
                this.updateOrderStatus(paymentResponse.getOrderId(), OrderStatus.ORDER_CANCELLED);
                System.out.println("Payment failed for order: " + paymentResponse.getOrderId());
            }
        };
    }

    // Choreography: Handle Inventory Response  
    @Bean
    public Consumer<InventoryResponseDTO> inventoryConsumer() {
        return inventoryResponse -> {
            if (InventoryStatus.AVAILABLE.equals(inventoryResponse.getStatus())) {
                this.updateOrderStatus(inventoryResponse.getOrderId(), OrderStatus.ORDER_COMPLETED);
                System.out.println("Order completed successfully: " + inventoryResponse.getOrderId());
            } else {
                this.updateOrderStatus(inventoryResponse.getOrderId(), OrderStatus.ORDER_CANCELLED);
                // In choreography, we need to compensate the payment
                this.compensatePayment(inventoryResponse);
                System.out.println("Inventory not available for order: " + inventoryResponse.getOrderId() + 
                                 ". Payment compensation initiated.");
            }
        };
    }

    private void emitOrderCreatedEvent(OrderRequestDTO orderRequestDTO){
        this.sink.tryEmitNext(this.getOrchestratorRequestDTO(orderRequestDTO));
    }

    private void updateOrderStatus(UUID orderId, OrderStatus status) {
        this.purchaseOrderRepository.findById(orderId)
                .doOnNext(purchaseOrder -> purchaseOrder.setStatus(status))
                .flatMap(this.purchaseOrderRepository::save)
                .subscribe();
    }

    private void compensatePayment(InventoryResponseDTO inventoryResponse) {
        // In choreography pattern, we publish a compensation event
        // Payment service should listen for this and revert the transaction
        System.out.println("Publishing payment compensation event for order: " + inventoryResponse.getOrderId());
        // TODO: Emit compensation event to payment service
    }

    private PurchaseOrder dtoToEntity(final OrderRequestDTO dto){
        PurchaseOrder purchaseOrder = new PurchaseOrder();
        purchaseOrder.setId(dto.getOrderId());
        purchaseOrder.setProductId(dto.getProductId());
        purchaseOrder.setUserId(dto.getUserId());
        purchaseOrder.setStatus(OrderStatus.ORDER_CREATED);
        purchaseOrder.setPrice(PRODUCT_PRICE.get(purchaseOrder.getProductId()));
        return purchaseOrder;
    }

    private OrderResponseDTO entityToDto(final PurchaseOrder purchaseOrder){
        OrderResponseDTO dto = new OrderResponseDTO();
        dto.setOrderId(purchaseOrder.getId());
        dto.setProductId(purchaseOrder.getProductId());
        dto.setUserId(purchaseOrder.getUserId());
        dto.setStatus(purchaseOrder.getStatus());
        dto.setAmount(purchaseOrder.getPrice());
        return dto;
    }

    public OrchestratorRequestDTO getOrchestratorRequestDTO(OrderRequestDTO orderRequestDTO){
        OrchestratorRequestDTO requestDTO = new OrchestratorRequestDTO();
        requestDTO.setUserId(orderRequestDTO.getUserId());
        requestDTO.setAmount(PRODUCT_PRICE.get(orderRequestDTO.getProductId()));
        requestDTO.setOrderId(orderRequestDTO.getOrderId());
        requestDTO.setProductId(orderRequestDTO.getProductId());
        return requestDTO;
    }

}
