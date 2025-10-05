# Guia de Ejecucion - Saga Choreography

Esta guia te ayudara a ejecutar el proyecto de Saga Choreography paso a paso.

## Prerequisitos

- Java 11 o superior instalado
- Maven 3.6 o superior instalado
- Docker y Docker Compose instalados
- Git instalado

## Arquitectura del Proyecto

El proyecto implementa el patron Saga Choreography con los siguientes componentes:

- **Order Service** (Puerto 8080): Gestiona ordenes y coordina el flujo
- **Payment Service** (Puerto 8082): Procesa pagos automaticamente
- **Inventory Service** (Puerto 8081): Gestiona inventario y stock
- **Apache Kafka**: Sistema de mensajeria para eventos asincrónos
- **Zookeeper**: Coordinador para Kafka

## Flujo de Choreography

1. **Orden Creada** → Evento `order-created` enviado a Kafka
2. **Pago Procesado** → Payment Service procesa y envia evento `payment-processed`
3. **Inventario Verificado** → Inventory Service verifica stock y envia evento `inventory-processed`
4. **Estado Actualizado** → Order Service actualiza el estado final de la orden

## Pasos de Ejecucion

### Paso 1: Preparar el Entorno

1. **Clonar el repositorio:**
   ```bash
   git clone <url-del-repositorio>
   cd saga-orchestration
   ```

2. **Verificar la rama correcta:**
   ```bash
   git checkout choreography
   ```

### Paso 2: Iniciar Infraestructura Kafka

1. **Iniciar Kafka y Zookeeper con Docker:**
   ```bash
   docker-compose up -d
   ```

2. **Verificar que los contenedores esten corriendo:**
   ```bash
   docker-compose ps
   ```

   Deberias ver Kafka y Zookeeper en estado "Up".

### Paso 3: Compilar el Proyecto

1. **Compilar todos los modulos:**
   ```bash
   mvn clean compile
   ```

   Este comando compilara:
   - common-dto
   - order-service
   - payment-service
   - inventory-service
   - order-orchestrator

### Paso 4: Iniciar los Microservicios

Necesitas abrir **3 terminales separadas** para ejecutar cada servicio:

#### Terminal 1 - Order Service
```bash
mvn spring-boot:run -pl order-service
```
- Se iniciara en el puerto **8080**
- Logs mostraran "Started OrderApplication"

#### Terminal 2 - Payment Service
```bash
mvn spring-boot:run -pl payment-service
```
- Se iniciara en el puerto **8082**
- Logs mostraran "Started PaymentApplication"

#### Terminal 3 - Inventory Service
```bash
mvn spring-boot:run -pl inventory-service
```
- Se iniciara en el puerto **8081**
- Logs mostraran "Started InventoryApplication"

### Paso 5: Verificar el Estado de los Servicios

1. **Verificar Order Service:**
   ```bash
   curl http://localhost:8080/order/all
   ```

2. **Verificar conectividad Kafka:**
   - Los logs de cada servicio deben mostrar conexiones exitosas a Kafka
   - Buscar mensajes como "Successfully joined group" en los logs

### Paso 6: Probar el Flujo de Choreography

#### Crear una Orden

**PowerShell:**
```powershell
Invoke-WebRequest -Uri "http://localhost:8080/order/create" -Method POST -Headers @{"Content-Type"="application/json"} -Body '{"userId": 1, "productId": 2, "amount": 100}'
```

**Linux/macOS:**
```bash
curl -X POST http://localhost:8080/order/create \
  -H "Content-Type: application/json" \
  -d '{"userId": 1, "productId": 2, "amount": 100}'
```

#### Verificar el Procesamiento

1. **Consultar todas las ordenes:**
   ```bash
   curl http://localhost:8080/order/all
   ```

2. **Verificar los logs:**
   - **Order Service**: Mostrara la creacion de la orden
   - **Payment Service**: Mostrara el procesamiento del pago
   - **Inventory Service**: Mostrara la verificacion del inventario

## Estados de las Ordenes

- **ORDER_CREATED**: Orden creada inicialmente
- **ORDER_PAYMENT_APPROVED**: Pago procesado exitosamente
- **ORDER_COMPLETED**: Flujo completo exitoso (con inventario)
- **ORDER_CANCELLED**: Orden cancelada por falta de inventario

## Endpoints Disponibles

### Order Service (Puerto 8080)
- `POST /order/create` - Crear nueva orden
- `GET /order/all` - Consultar todas las ordenes

### Estructura de Request para Crear Orden
```json
{
  "userId": 1,
  "productId": 2,
  "amount": 100
}
```

## Solucion de Problemas

### Error: Puerto en Uso
Si algun puerto esta ocupado:
```bash
# Windows
netstat -ano | findstr :8080
taskkill /PID <PID> /F

# Linux/macOS
lsof -ti:8080 | xargs kill -9
```

### Error: Kafka No Disponible
1. Verificar Docker:
   ```bash
   docker-compose ps
   ```

2. Reiniciar Kafka:
   ```bash
   docker-compose down
   docker-compose up -d
   ```

### Error: Dependencia Circular
Si el Inventory Service no inicia, verificar que:
- No existan multiples archivos de configuracion (application.properties y application.yaml)
- Las dependencias esten correctamente configuradas

### Logs No Muestran Eventos
Verificar que:
- Todos los servicios esten conectados a Kafka
- Los topicos se hayan creado automaticamente
- Los consumer groups esten asignados correctamente

## Verificacion del Funcionamiento

### Señales de Exito

1. **Kafka Connectivity:**
   ```
   Cluster ID: [ID]
   Successfully joined group with generation
   ```

2. **Event Processing:**
   ```
   Payment Service: Processing order [ID]
   Inventory Service: Processing approved payment for order [ID]
   ```

3. **Orden Completada:**
   El status de la orden cambia de `ORDER_CREATED` a `ORDER_PAYMENT_APPROVED`

## Detener el Sistema

1. **Detener servicios:** Presionar `Ctrl+C` en cada terminal

2. **Detener Kafka:**
   ```bash
   docker-compose down
   ```

## Inventario Inicial

El sistema inicia con el siguiente inventario:
- Producto 1: 5 unidades
- Producto 2: 5 unidades  
- Producto 3: 5 unidades

## Estructura del Proyecto

```
saga-orchestration/
├── common-dto/          # DTOs compartidos
├── order-service/       # Servicio de ordenes
├── payment-service/     # Servicio de pagos
├── inventory-service/   # Servicio de inventario
├── order-orchestrator/  # Orquestador (no usado en choreography)
├── docker-compose.yaml  # Configuracion de Kafka
└── pom.xml             # Configuracion Maven principal
```

Esta guia te permitira ejecutar completamente el patron Saga Choreography y observar como los microservicios se comunican de forma asincrona mediante eventos de Kafka.