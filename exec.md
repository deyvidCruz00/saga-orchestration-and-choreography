# Terminal 1 - Order Service (puerto 8080)
cd order-service
java -jar target/order-service-0.0.1-SNAPSHOT.jar

# Terminal 2 - Inventory Service (puerto 8081)  
cd inventory-service
java -jar target/inventory-service-0.0.1-SNAPSHOT.jar

# Terminal 3 - Payment Service (puerto 8082)
cd payment-service
java -jar target/payment-service-0.0.1-SNAPSHOT.jar

# Terminal 4 - Order Orchestrator (puerto 8083)
cd order-orchestrator
java -jar target/order-orchestrator-0.0.1-SNAPSHOT.jar

(Get-NetTCPConnection | Where-Object {$_.LocalPort -in 8080,8081,8082,8083 -and $_.State -eq "Listen"}).LocalPort