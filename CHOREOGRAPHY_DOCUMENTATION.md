# Documentación: Transformación de Saga Orchestration a Saga Choreography

## Índice
1. [Introducción](#introducción)
2. [Arquitectura Original vs Nueva](#arquitectura-original-vs-nueva)
3. [Cambios Implementados](#cambios-implementados)
4. [Configuración de Eventos](#configuración-de-eventos)
5. [Flujo de Comunicación](#flujo-de-comunicación)
6. [Pruebas](#pruebas)
7. [Ventajas y Desventajas](#ventajas-y-desventajas)
8. [Conclusiones](#conclusiones)

## Introducción

Este documento describe la transformación completa del proyecto de un patrón **Saga Orchestration** a un patrón **Saga Choreography**. La migración elimina la dependencia de un orquestador centralizado y permite que los microservicios se comuniquen directamente mediante eventos asíncronos a través de Apache Kafka.

### Definiciones

- **Saga Orchestration**: Patrón donde un coordinador central (orquestador) dirige la secuencia de transacciones entre servicios.
- **Saga Choreography**: Patrón donde cada servicio conoce sus responsabilidades y reacciona a eventos sin coordinación central.

## Arquitectura Original vs Nueva

### Arquitectura Original (Orchestration)

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Order Service │    │ Order Orchestrator│    │ Payment Service │
│                 │◄───┤                  ├───►│                 │
│                 │    │                  │    │                 │
└─────────────────┘    │                  │    └─────────────────┘
                       │                  │    
┌─────────────────┐    │                  │    
│Inventory Service│◄───┤                  │    
│                 │    │                  │    
└─────────────────┘    └──────────────────┘    
```

**Características:**
- Comunicación síncrona dirigida por el orquestador
- Punto único de fallo
- Acoplamiento fuerte entre servicios
- Control centralizado de la lógica de negocio

### Nueva Arquitectura (Choreography)

```
┌─────────────────┐    order-created     ┌─────────────────┐
│   Order Service ├────────────────────►│ Payment Service │
│                 │                      │                 │
│                 │◄─────────────────────┤                 │
└─────────────────┘   payment-processed  └─────────────────┘
         ▲                                        │
         │                                        │
         │ inventory-processed                    │ payment-processed
         │                                        ▼
┌─────────────────┐                      ┌─────────────────┐
│Inventory Service│                      │     Kafka       │
│                 │◄─────────────────────┤   Event Bus     │
└─────────────────┘                      └─────────────────┘
```

**Características:**
- Comunicación asíncrona basada en eventos
- Sin punto único de fallo
- Bajo acoplamiento entre servicios
- Lógica de negocio distribuida

## Cambios Implementados

### 1. Order Service

#### Modificaciones en OrderService.java

**Archivos modificados:**
- `order-service/src/main/java/com/vinsguru/order/service/OrderService.java`

**Cambios principales:**

#### **¿Por qué Consumer Functions?**

En el patrón Choreography, cada servicio debe reaccionar a eventos específicos sin esperar instrucciones de un coordinador central. Spring Cloud Stream utiliza el patrón **Function-as-a-Service** donde las funciones `Consumer<T>` son componentes reactivos que:

- **Escuchan automáticamente** los tópicos de Kafka configurados
- **Procesan eventos de forma asíncrona** sin bloquear el servicio
- **Mantienen el bajo acoplamiento** entre servicios
- **Garantizan la entrega y procesamiento** de mensajes mediante consumer groups

1. **Adición de Consumer Functions:**

**a) Payment Consumer - Reacción a Eventos de Pago:**
```java
@Bean
public Consumer<PaymentResponseDTO> paymentConsumer() {
    return paymentResponse -> {
        // Solo procesa pagos aprobados - Patrón de Filtrado de Eventos
        if (PaymentStatus.PAYMENT_APPROVED.equals(paymentResponse.getStatus())) {
            this.updateOrderStatus(paymentResponse.getOrderId(), OrderStatus.ORDER_PAYMENT_APPROVED);
            System.out.println("Payment approved for order: " + paymentResponse.getOrderId() + 
                             ". Inventory service will automatically pick this up.");
        } else {
            // Manejo de fallos - Patrón de Compensación
            this.updateOrderStatus(paymentResponse.getOrderId(), OrderStatus.ORDER_CANCELLED);
            System.out.println("Payment failed for order: " + paymentResponse.getOrderId());
        }
    };
}
```

**¿Por qué este Consumer?**
- **Desacoplamiento**: El Order Service no necesita llamar directamente al Payment Service
- **Reactividad**: Responde inmediatamente cuando el pago es procesado
- **Escalabilidad**: Múltiples instancias pueden procesar eventos en paralelo
- **Resiliencia**: Si falla, el mensaje permanece en Kafka para reintento

**b) Inventory Consumer - Reacción a Eventos de Inventario:**
```java
@Bean
public Consumer<InventoryResponseDTO> inventoryConsumer() {
    return inventoryResponse -> {
        if (InventoryStatus.AVAILABLE.equals(inventoryResponse.getStatus())) {
            this.updateOrderStatus(inventoryResponse.getOrderId(), OrderStatus.ORDER_COMPLETED);
            System.out.println("Order completed successfully: " + inventoryResponse.getOrderId());
        } else {
            this.updateOrderStatus(inventoryResponse.getOrderId(), OrderStatus.ORDER_CANCELLED);
            this.compensatePayment(inventoryResponse);
            System.out.println("Inventory not available for order: " + inventoryResponse.getOrderId() + 
                             ". Payment compensation initiated.");
        }
    };
}
```

2. **Importaciones adicionales:**
```java
import org.springframework.context.annotation.Bean;
import java.util.function.Consumer;
```

#### Configuración YAML - Spring Cloud Stream

**Archivo:** `order-service/src/main/resources/application.yaml`

```yaml
spring:
  application:
    name: order-service
  r2dbc:
    url: r2dbc:h2:mem:///testdb
  cloud:
    function:
      # Define las funciones disponibles para Spring Cloud Stream
      definition: supplier;paymentConsumer;inventoryConsumer
    stream:
      bindings:
        # Salida: Publica eventos cuando se crea una orden
        supplier-out-0:
          destination: order-created        # Tópico de Kafka
          group: order-service-group       # Consumer Group para balanceado de carga
        # Entrada: Escucha eventos de pagos procesados
        paymentConsumer-in-0:
          destination: payment-processed    # Tópico de Kafka
          group: order-service-group       # Mismo grupo para garantizar orden
        # Entrada: Escucha eventos de inventario procesado
        inventoryConsumer-in-0:
          destination: inventory-processed  # Tópico de Kafka
          group: order-service-group       # Mismo grupo para garantizar orden
      kafka:
        binder:
          brokers: localhost:9092          # Dirección del cluster Kafka
```

**¿Por qué esta Configuración?**

- **Function Definition**: Spring Cloud Stream mapea automáticamente las funciones `@Bean` a los bindings
- **Destinations**: Los tópicos de Kafka actúan como el "bus de eventos" para la comunicación
- **Consumer Groups**: Garantizan que cada evento sea procesado por una sola instancia del servicio
- **Naming Convention**: `funcionName-in/out-index` es el patrón estándar de Spring Cloud Stream

### 2. Payment Service

#### Modificaciones en PaymentService.java

**Archivos modificados:**
- `payment-service/src/main/java/com/vinsguru/payment/service/PaymentService.java`

**Cambios principales:**

1. **Adición de Order Consumer:**
```java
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
```

2. **Importaciones adicionales:**
```java
import org.springframework.context.annotation.Bean;
import java.util.function.Consumer;
```

#### Nueva Configuración de Eventos - PaymentEventConfig

**¿Por qué una Clase de Configuración Separada?**

En el patrón Choreography, separar la configuración de eventos del servicio de negocio es una práctica recomendada porque:

1. **Separación de Responsabilidades**: La lógica de negocio se mantiene separada de la configuración de eventos
2. **Mantenibilidad**: Facilita cambios en la configuración sin afectar la lógica de negocio
3. **Testabilidad**: Permite mockear fácilmente los componentes de eventos en las pruebas
4. **Reutilización**: Los beans de configuración pueden ser compartidos entre diferentes servicios

**Archivo:** `payment-service/src/main/java/com/vinsguru/payment/config/PaymentEventConfig.java`

```java
package com.vinsguru.payment.config;

import com.vinsguru.dto.PaymentResponseDTO;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Sinks;
import reactor.core.publisher.Flux;
import java.util.function.Supplier;

@Configuration
public class PaymentEventConfig {

    // Bean para el Sink reactivo - Canal de comunicación interno
    @Bean
    public Sinks.Many<PaymentResponseDTO> paymentSink() {
        // Multicast: Permite múltiples suscriptores
        // onBackpressureBuffer: Maneja la presión mediante buffering
        return Sinks.many().multicast().onBackpressureBuffer();
    }

    // Bean Supplier - Publica eventos al exterior
    @Bean
    public Supplier<Flux<PaymentResponseDTO>> supplier() {
        // Convierte el Sink en un Flux para Spring Cloud Stream
        return () -> paymentSink().asFlux();
    }
}
```

**Arquitectura de Publicación de Eventos:**

1. **Sinks.Many**: Actúa como un "canal interno" donde el servicio emite eventos
2. **Supplier Function**: Spring Cloud Stream la conecta automáticamente con Kafka
3. **Flux**: Proporciona el stream reactivo para el procesamiento asíncrono
4. **Multicast**: Permite que múltiples consumidores reciban el mismo evento

**¿Por qué Reactor (Sinks/Flux)?**
- **Asíncrono**: No bloquea el hilo principal durante la publicación
- **Backpressure**: Maneja automáticamente la presión cuando hay muchos eventos
- **Composable**: Permite transformaciones y filtros en el stream de eventos
- **Spring Integration**: Se integra perfectamente con Spring Cloud Stream

import java.util.function.Supplier;

@Configuration
public class PaymentEventConfig {

    @Bean
    public Sinks.Many<PaymentResponseDTO> paymentSink() {
        return Sinks.many().multicast().onBackpressureBuffer();
    }

    @Bean
    public Supplier<PaymentResponseDTO> paymentSupplier(Sinks.Many<PaymentResponseDTO> sink) {
        return () -> sink.asFlux().blockFirst();
    }
}
```

#### Configuración YAML

**Archivo:** `payment-service/src/main/resources/application.properties`

```properties
server.port=8082
spring.application.name=payment-service

# Spring Cloud Stream Configuration
spring.cloud.function.definition=orderConsumer;paymentSupplier
spring.cloud.stream.bindings.orderConsumer-in-0.destination=order-created
spring.cloud.stream.bindings.orderConsumer-in-0.group=payment-service-group
spring.cloud.stream.bindings.paymentSupplier-out-0.destination=payment-processed
spring.cloud.stream.bindings.paymentSupplier-out-0.group=payment-service-group
spring.cloud.stream.kafka.binder.brokers=localhost:9092
```

### 3. Inventory Service

#### Modificaciones en InventoryService.java

**Archivos modificados:**
- `inventory-service/src/main/java/com/vinsguru/inventory/service/InventoryService.java`

**Cambios principales:**

1. **Adición de Payment Consumer:**
```java
@Bean
public Consumer<PaymentResponseDTO> paymentConsumer() {
    return paymentResponse -> {
        // Only process if payment was approved
        if (PaymentStatus.PAYMENT_APPROVED.equals(paymentResponse.getStatus())) {
            System.out.println("Inventory Service: Processing approved payment for order " + 
                             paymentResponse.getOrderId());
            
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
    };
}
```

2. **Importaciones adicionales:**
```java
import org.springframework.context.annotation.Bean;
import java.util.function.Consumer;
```

#### Nueva Configuración de Eventos - InventoryEventConfig

**Solución al Problema de Dependencia Circular**

Durante la implementación, se encontró un problema de dependencia circular entre `InventoryService` (que necesitaba `inventorySink`) y `InventoryEventConfig` (que necesitaba `inventoryService` para el Consumer). La solución implementada fue:

**Archivo:** `inventory-service/src/main/java/com/vinsguru/inventory/config/InventoryEventConfig.java`

```java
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
        // Crear el sink y configurarlo en el servicio para evitar circular dependency
        Sinks.Many<InventoryResponseDTO> sink = Sinks.many().multicast().onBackpressureBuffer();
        inventoryService.setInventorySink(sink);
        return sink;
    }

    @Bean
    public Supplier<Flux<InventoryResponseDTO>> supplier() {
        return () -> inventorySink().asFlux();
    }

    // Consumer movido desde InventoryService para evitar Bean en @Service
    @Bean
    public Consumer<PaymentResponseDTO> paymentConsumer() {
        return paymentResponse -> {
            inventoryService.processPaymentEvent(paymentResponse);
        };
    }
}
```

**¿Por qué Esta Arquitectura?**

1. **Separación Clara**: El `@Service` maneja lógica de negocio, `@Configuration` maneja beans de eventos
2. **Solución de Dependencia Circular**: Se usa setter injection en lugar de constructor/field injection
3. **Bean Consumer**: Se mueve desde el Service a la Configuration siguiendo las mejores prácticas
4. **Delegación**: El Consumer delega la lógica al método `processPaymentEvent()` del Service

**Cambio en InventoryService.java**:
```java
// Cambio de @Autowired a setter injection
private Sinks.Many<InventoryResponseDTO> inventorySink;

public void setInventorySink(Sinks.Many<InventoryResponseDTO> inventorySink) {
    this.inventorySink = inventorySink;
}

// Método para procesar eventos (llamado desde Configuration)
public void processPaymentEvent(PaymentResponseDTO paymentResponse) {
    // Lógica de procesamiento movida aquí desde el Consumer
}
```
```

#### Configuración YAML

**Archivo:** `inventory-service/src/main/resources/application.yaml`

```yaml
server:
  port: 8081

spring.cloud.stream:
  function:
    definition: paymentConsumer;supplier
  bindings:
    paymentConsumer-in-0:
      destination: payment-processed
      group: inventory-service-group
    supplier-out-0:
      destination: inventory-processed
  kafka:
    binder:
      brokers: localhost:9092
      replication-factor: 1
```

### 4. Actualizaciones en Enums - Estados Extendidos para Choreography

**¿Por qué Actualizar los Enums?**

En el patrón Choreography, necesitamos estados más granulares para representar el progreso de la transacción distribuida a través de múltiples servicios. Cada estado representa un hito específico en el flujo de eventos.

#### OrderStatus Enum - Estados del Ciclo de Vida de la Orden

**Archivo:** `common-dto/src/main/java/com/vinsguru/enums/OrderStatus.java`

```java
public enum OrderStatus {
    ORDER_CREATED,           // Estado inicial - orden creada
    ORDER_PAYMENT_APPROVED,  // Pago procesado exitosamente
    ORDER_COMPLETED,         // Flujo completo - inventario confirmado
    ORDER_CANCELLED          // Falló pago o inventario no disponible
}
```

**Evolución de Estados:**
```
ORDER_CREATED → ORDER_PAYMENT_APPROVED → ORDER_COMPLETED
      ↓                    ↓                     ↓
 ORDER_CANCELLED ← ORDER_CANCELLED    [Estado Final]
```

**¿Por qué Estos Estados?**

- **ORDER_CREATED**: Punto de partida, se emite evento `order-created`
- **ORDER_PAYMENT_APPROVED**: Confirma que el pago fue exitoso, importante para la coordinación
- **ORDER_COMPLETED**: Estado final exitoso, toda la transacción distribuida completada
- **ORDER_CANCELLED**: Estado final de fallo, puede ocurrir en cualquier etapa

#### PaymentStatus Enum - Estados de Procesamiento de Pago

**Archivo:** `common-dto/src/main/java/com/vinsguru/enums/PaymentStatus.java`

```java
public enum PaymentStatus {
    PAYMENT_APPROVED,        // Pago exitoso - continúa el flujo
    PAYMENT_REJECTED         // Pago fallido - activa compensación
}
```

**¿Por qué Solo Dos Estados?**

- **Simplicidad**: En Choreography, cada servicio debe tomar decisiones binarias claras
- **Event-Driven**: Cada estado dispara un comportamiento específico en otros servicios
- **Idempotencia**: Estados simples facilitan el reintento y la idempotencia

#### InventoryStatus Enum - Estados de Disponibilidad de Inventario

**Archivo:** `common-dto/src/main/java/com/vinsguru/enums/InventoryStatus.java`

```java
public enum InventoryStatus {
    AVAILABLE,               // Inventario disponible - orden puede completarse
    UNAVAILABLE              // Sin stock - requiere compensación de pago
}
```

**Impacto en el Flujo:**

- **AVAILABLE**: Orden se completa → `ORDER_COMPLETED`
- **UNAVAILABLE**: Activa compensación → Reversa el pago → `ORDER_CANCELLED`

### 5. Patrón de Compensación - Saga Pattern Implementation

En el patrón Choreography, cada servicio debe implementar compensación para mantener la consistencia eventual:

```java
// En OrderService - Compensación por inventario no disponible
if (InventoryStatus.UNAVAILABLE.equals(inventoryResponse.getStatus())) {
    this.updateOrderStatus(inventoryResponse.getOrderId(), OrderStatus.ORDER_CANCELLED);
    this.compensatePayment(inventoryResponse); // Reversa el pago
    System.out.println("Inventory not available - Payment compensation initiated.");
}
```

**¿Por qué es Crucial la Compensación?**

1. **Consistencia Eventual**: Sin transacciones ACID distribuidas, necesitamos compensación manual
2. **Tolerancia a Fallos**: Si un paso falla, debemos deshacer los pasos anteriores
3. **Integridad de Datos**: Evita estados inconsistentes (ej: pago cobrado sin inventario)
4. **User Experience**: Proporciona feedback claro sobre el estado de la transacción
spring.cloud.stream.bindings.inventorySupplier-out-0.destination=inventory-processed
spring.cloud.stream.bindings.inventorySupplier-out-0.group=inventory-service-group
spring.cloud.stream.kafka.binder.brokers=localhost:9092
```

### 4. Actualizaciones en Common-DTO

#### Nuevos Estados de Orden

**Archivo:** `common-dto/src/main/java/com/vinsguru/enums/OrderStatus.java`

```java
public enum OrderStatus {
    ORDER_CREATED,
    ORDER_CANCELLED,
    ORDER_COMPLETED,
    ORDER_PAYMENT_APPROVED,    // Nuevo estado
    ORDER_INVENTORY_CHECKED    // Nuevo estado
}
```

## Configuración de Eventos

### Tópicos Kafka Utilizados

| Tópico | Productor | Consumidor | Propósito |
|--------|-----------|------------|-----------|
| `order-created` | Order Service | Payment Service | Notificar nueva orden creada |
| `payment-processed` | Payment Service | Order Service, Inventory Service | Notificar resultado del pago |
| `inventory-processed` | Inventory Service | Order Service | Notificar resultado del inventario |

### Consumer Groups

| Servicio | Consumer Group | Tópicos Suscritos |
|----------|----------------|-------------------|
| Order Service | `order-service-group` | `payment-processed`, `inventory-processed` |
| Payment Service | `payment-service-group` | `order-created` |
| Inventory Service | `inventory-service-group` | `payment-processed` |

## Flujo de Comunicación

### Secuencia de Eventos Exitosa

```
1. Cliente → POST /order/create
2. Order Service → Crea orden con estado ORDER_CREATED
3. Order Service → Publica evento "order-created"
4. Payment Service → Consume "order-created"
5. Payment Service → Procesa pago
6. Payment Service → Publica evento "payment-processed" (APPROVED)
7. Order Service → Consume "payment-processed"
8. Order Service → Actualiza estado a ORDER_PAYMENT_APPROVED
9. Inventory Service → Consume "payment-processed"
10. Inventory Service → Verifica inventario
11. Inventory Service → Publica evento "inventory-processed" (AVAILABLE)
12. Order Service → Consume "inventory-processed"
13. Order Service → Actualiza estado a ORDER_COMPLETED
```

### Flujo de Compensación

En caso de fallo en cualquier paso:

1. **Fallo de Pago:**
   - Payment Service publica "payment-processed" con estado REJECTED
   - Order Service actualiza estado a ORDER_CANCELLED

2. **Fallo de Inventario:**
   - Inventory Service publica "inventory-processed" con estado UNAVAILABLE
   - Order Service actualiza estado a ORDER_CANCELLED
   - Order Service ejecuta compensación de pago

## Pruebas

### Configuración del Entorno de Pruebas

#### Prerequisitos

1. **Docker y Docker Compose** instalados
2. **Java 17+** configurado
3. **Maven 3.6+** instalado

#### Inicio de Infraestructura

```bash
# Iniciar Kafka y Zookeeper
docker-compose up -d

# Verificar que los contenedores estén corriendo
docker-compose ps
```

#### Compilación del Proyecto

```bash
# Compilar todos los módulos
mvn clean package -DskipTests

# Verificar que todos los JARs se generaron correctamente
ls -la */target/*.jar
```

### Ejecución de Servicios

#### Iniciar Servicios en Orden

```bash
# Terminal 1: Order Service
cd order-service
java -jar target/order-service-0.0.1-SNAPSHOT.jar

# Terminal 2: Payment Service  
cd payment-service
java -jar target/payment-service-0.0.1-SNAPSHOT.jar

# Terminal 3: Inventory Service
cd inventory-service
java -jar target/inventory-service-0.0.1-SNAPSHOT.jar
```
## Verificación 

### Comandos de Verificación

**1. Verificar Puertos en Uso:**
```powershell
(Get-NetTCPConnection | Where-Object {$_.LocalPort -in 8080,8081,8082,8083 -and $_.State -eq "Listen"}).LocalPort
```

**2. Verificar Servicios Funcionando:**
```bash
# Order Service
curl http://localhost:8080/order/all

# Crear Orden
curl -X POST http://localhost:8080/order/create \
  -H "Content-Type: application/json" \
  -d '{"userId": 1, "productId": 2, "amount": 100}'
```
