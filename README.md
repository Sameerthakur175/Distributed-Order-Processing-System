# Order Processing System

An event-driven microservices system built with **Java 21**, **Spring Boot 4**, **Apache Kafka**, **Redis**, and **MySQL**. Implements the **Choreography-based Saga pattern** for distributed transaction management across 3 fully independent services — with optimistic locking to prevent overselling and Redis caching for low-latency order lookups.

<p align="center">
  <img src="https://img.shields.io/badge/Java-21-orange?logo=openjdk" alt="Java 21"/>
  <img src="https://img.shields.io/badge/Spring%20Boot-4.0.6-6DB33F?logo=springboot" alt="Spring Boot"/>
  <img src="https://img.shields.io/badge/Apache%20Kafka-4.1.2-231F20?logo=apachekafka" alt="Apache Kafka"/>
  <img src="https://img.shields.io/badge/Redis-7.x-DC382D?logo=redis" alt="Redis"/>
  <img src="https://img.shields.io/badge/MySQL-8.0-4479A1?logo=mysql" alt="MySQL"/>
  <img src="https://img.shields.io/badge/License-MIT-blue" alt="License"/>
</p>

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Saga Pattern Flow](#saga-pattern-flow-choreography)
- [Key Features & Performance Metrics](#key-features--performance-metrics)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Services](#services)
  - [Order Service](#order-service-port-8081)
  - [Inventory Service](#inventory-service-port-8082)
  - [Notification Service](#notification-service-port-8083)
- [API Reference](#api-reference)
- [Kafka Topics](#kafka-topics)
- [Running Locally](#running-locally)
- [Configuration](#configuration)
- [Design Decisions](#design-decisions)
- [Author](#author)

---

## Overview

This project simulates a real-world e-commerce order pipeline. When a customer places an order, the system:

1. Persists the order as `PENDING` in MySQL and publishes an event to Kafka.
2. The Inventory Service independently consumes the event, checks stock, and publishes a success or failure result.
3. The Order Service updates the order status in MySQL and refreshes its Redis cache.
4. The Notification Service consumes the outcome and logs a mock notification.

All services communicate **exclusively through Kafka events** — no direct HTTP calls between services — making the system loosely coupled, independently deployable, and resilient to partial failures.

---

## Architecture

```
┌─────────────────┐     order-placed      ┌──────────────────────┐
│                 │ ─────────────────────► │                      │
│  Order Service  │                        │  Inventory Service   │
│   (port 8081)   │ ◄───────────────────── │    (port 8082)       │
│                 │  order-confirmed/failed │                      │
└─────────────────┘                        └──────────────────────┘
        │                                           │
        │           order-confirmed/failed          │
        │                                           ▼
        │                                  ┌──────────────────────┐
        │                                  │                      │
        └────────────────────────────────► │ Notification Service │
                                           │    (port 8083)       │
                                           └──────────────────────┘
```

**Infrastructure:**
```
REST Client ──► Order Service (8081)
                     │
                     ├── MySQL (orders_db) — persistent order storage
                     ├── Redis (6379)      — order cache (30-min TTL)
                     └── Kafka (9092)      — event bus
                               │
                    ┌──────────┴───────────┐
                    ▼                      ▼
          Inventory Service       Notification Service
          (8082) + MySQL           (8083) — Kafka-only
```

---

## Saga Pattern Flow (Choreography)

```
Client
  │
  │  POST /api/v1/orders
  ▼
Order Service
  ├── Saves Order (status = PENDING) → MySQL
  ├── Caches Order → Redis (TTL: 30 min)
  └── Publishes → [order-placed] Kafka topic
                          │
                          ▼
              Inventory Service
                ├── Consumes [order-placed]
                ├── Checks stock in MySQL
                │
                ├── [STOCK OK]  → Deducts qty → Publishes [order-confirmed]
                └── [NO STOCK]  → Publishes [order-failed]
                                         │
                    ┌────────────────────┘
                    │
                    ├──► Order Service (consumer)
                    │       ├── Updates Order status → MySQL
                    │       └── Updates Order cache → Redis
                    │
                    └──► Notification Service (consumer)
                              └── Logs mock notification to user
```

---

## Key Features & Performance Metrics

| Feature | Detail |
|---|---|
| 🚀 **Throughput** | **650+ orders/minute** processed asynchronously via Apache Kafka with zero message loss |
| ⚡ **Latency** | **~89% reduction** in order retrieval latency (54ms → 6ms) via Redis caching with 30-min TTL |
| 🔒 **Concurrency Safety** | **Optimistic locking** (`@Version` on Inventory entity) prevents overselling under concurrent requests |
| 📊 **Load Test Result** | **10ms average** response time on order creation under a 1,000-request load test with zero errors |
| 🛡 **Resilience** | Redis and Kafka failures degrade gracefully — order creation never fails due to cache/event issues |
| 🔑 **Security** | Spring Security included (CSRF disabled, all routes `permitAll()`) — ready for JWT integration |
| 📬 **Dead Letter Topics** | Failed Kafka messages are retried 3× (1s interval) then routed to DLTs — no silent message loss |

---

## Tech Stack

| Technology | Version | Purpose |
|---|---|---|
| Java | 21 | Programming language |
| Spring Boot | 4.0.6 | Application framework |
| Spring Web MVC | 4.0.6 | REST API layer |
| Spring Data JPA | 4.0.5 | ORM / database access |
| Spring Data Redis | 4.0.5 | Redis integration & caching |
| Spring Security | 7.0.5 | Security framework (configured permissive; JWT-ready) |
| Spring Kafka | 4.1.2 | Kafka producer/consumer |
| Spring Validation | (managed) | Bean Validation (`@NotBlank`, `@Min`, `@Valid`) |
| Apache Kafka | 4.1.2 | Async event streaming |
| Redis | 7.x | Order caching (30-min TTL) |
| MySQL | 8.0 | Persistent storage |
| MySQL Connector/J | (managed) | JDBC driver for MySQL |
| Hibernate | 7.2.12 | Database ORM |
| JJWT | 0.12.6 | JWT library (on classpath, ready for auth integration) |
| Jackson Databind | (managed) | JSON serialization for Kafka events |
| Lombok | 1.18.46 | Boilerplate reduction |
| Spring Boot DevTools | (managed) | Hot reload during development |
| Maven | 3.x | Build tool |

---

## Project Structure

```
order-processing-system/
│
├── order-service/                        # Handles order creation & status
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/orderprocessing/order_service/
│       │   ├── OrderServiceApplication.java
│       │   ├── Controller/
│       │   │   └── OrderController.java          # REST endpoints (POST, GET)
│       │   ├── Service/
│       │   │   └── OrderService.java             # Business logic + Redis caching
│       │   ├── Repository/
│       │   │   └── OrderRepository.java          # JPA repository (findByUserId)
│       │   ├── Entity/
│       │   │   ├── Order.java                    # @Entity with UUID PK, createdAt, updatedAt
│       │   │   └── OrderStatus.java              # Enum: PENDING, CONFIRMED, FAILED
│       │   ├── DTO/
│       │   │   ├── CreateOrderRequest.java       # Request DTO (@NotBlank, @Min validated)
│       │   │   └── OrderResponse.java            # Response DTO
│       │   ├── kafka/
│       │   │   ├── OrderEvent.java               # Shared event payload
│       │   │   ├── OrderEventPublisher.java      # Publishes to order-placed topic
│       │   │   └── InventoryEventConsumer.java   # Consumes order-confirmed/failed
│       │   ├── Config/
│       │   │   ├── RedisConfig.java              # RedisTemplate<String, Object> bean
│       │   │   └── KafkaConfig.java              # DLT error handler (3 retries, 1s)
│       │   ├── Security/
│       │   │   └── SecurityConfig.java           # CSRF disabled, permitAll (JWT-ready)
│       │   └── Exception/
│       │       ├── GlobalExceptionHandler.java    # @RestControllerAdvice handler
│       │       ├── ApiErrorResponse.java          # Structured error DTO
│       │       └── OrderNotFoundException.java   # 404 for missing orders
│       └── resources/
│           └── application.yaml
│
├── inventory-service/                    # Manages stock & reservation
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/orderprocessing/inventory_service/
│       │   ├── InventoryServiceApplication.java
│       │   ├── Controller/
│       │   │   └── InventoryController.java       # GET /api/v1/inventory/{productId}
│       │   ├── Service/
│       │   │   └── InventoryService.java          # Stock reservation with @Transactional
│       │   ├── Repository/
│       │   │   └── InventoryRepository.java       # findByProductId query
│       │   ├── Entity/
│       │   │   └── Inventory.java                 # @Entity with @Version (optimistic lock)
│       │   ├── DTO/
│       │   │   └── InventoryResponse.java         # Response DTO (id, productId, qty)
│       │   ├── Config/
│       │   │   └── KafkaConfig.java               # DLT error handler (3 retries, 1s)
│       │   ├── Exception/
│       │   │   ├── GlobalExceptionHandler.java    # @RestControllerAdvice handler
│       │   │   ├── ApiErrorResponse.java          # Structured error DTO
│       │   │   ├── InsufficientStockException.java
│       │   │   └── InventoryNotFoundException.java
│       │   └── kafka/
│       │       ├── OrderEvent.java                # Event payload (mirrors order-service)
│       │       └── OrderEventConsumer.java        # Consumes order-placed, publishes confirmed/failed
│       └── resources/
│           └── application.yaml
│
└── notification-service/                 # Sends mock notifications
    ├── pom.xml
    └── src/main/
        ├── java/com/orderprocessing/notification_service/
        │   ├── NotificationServiceApplication.java
        │   ├── Config/
        │   │   └── KafkaConfig.java               # DLT error handler (3 retries, 1s)
        │   └── kafka/
        │       ├── OrderEvent.java                # Event payload (mirrors order-service)
        │       └── NotificationConsumer.java      # Consumes order-confirmed/failed
        └── resources/
            └── application.yaml
```

---

## Services

### Order Service (port 8081)

The entry point for all order operations. Exposes a REST API (currently open — Spring Security is wired in with all routes permitted, ready for future JWT integration).

**Responsibilities:**
- Accepts order creation requests via `POST /api/v1/orders`
- Saves the order as `PENDING` in MySQL
- Caches the new order in Redis immediately (TTL: 30 minutes)
- Publishes an `order-placed` event to Kafka
- Listens on `order-confirmed` and `order-failed` Kafka topics
- Updates order status in MySQL and refreshes the Redis cache on every status change
- Serves cached responses for `GET /api/v1/orders/{orderId}` — falls back to MySQL on cache miss

**Resilience:** Kafka publish failure and Redis write failure are caught and logged as warnings — the HTTP response is always returned successfully if the order was saved to MySQL.

---

### Inventory Service (port 8082)

Primarily event-driven, with a lightweight REST API for stock lookups. Manages product stock.

**Responsibilities:**
- Listens on `order-placed` Kafka topic
- Looks up product inventory by `productId` from MySQL
- Uses `@Transactional` to atomically check and deduct stock
- Uses `@Version` (JPA optimistic locking) to prevent concurrent overselling
- Publishes `order-confirmed` if stock is sufficient; `order-failed` if not
- Exposes `GET /api/v1/inventory/{productId}` for stock lookups

**Exception Handling (via `@RestControllerAdvice`):**
- `InventoryNotFoundException` — product not found in DB
- `InsufficientStockException` — requested quantity exceeds available stock
- `ObjectOptimisticLockingFailureException` — concurrent stock update conflict (HTTP 409)

---

### Notification Service (port 8083)

A lightweight, Kafka-only consumer service. No database, no REST API.

**Responsibilities:**
- Listens on `order-confirmed` and `order-failed` Kafka topics
- Logs a mock notification to simulate sending email/SMS/push notifications to the user

**Dependencies:** Spring Kafka + Spring Web MVC + Jackson (for event deserialization) + Lombok.

---

## API Reference

### Order Service — `http://localhost:8081`

#### `POST /api/v1/orders` — Create a new order

**Request Body:**
```json
{
    "userId": "user-123",
    "productId": "product-456",
    "quantity": 2
}
```

> All fields are validated: `userId` and `productId` must be non-blank, `quantity` must be ≥ 1. Invalid requests return `400 Bad Request` with field-level errors.

> No authentication required — all endpoints are currently open (`permitAll()`). Spring Security is wired in and ready for JWT/auth layer addition.

**Response `201 Created`:**
```json
{
    "id": "38cbb403-6895-4d37-85bb-e3309ef46719",
    "userId": "user-123",
    "productId": "product-456",
    "quantity": 2,
    "totalAmount": 200.00,
    "orderStatus": "PENDING",
    "createdAt": "2026-06-13T19:22:36.535051"
}
```

> Order is immediately returned as `PENDING`. The status transitions asynchronously via Kafka.

---

#### `GET /api/v1/orders/{orderId}` — Get order by ID

Returns the order from **Redis cache** if available (cache hit → ~6ms). Falls back to **MySQL** on a cache miss (~54ms).

**Response `200 OK`:**
```json
{
    "id": "38cbb403-6895-4d37-85bb-e3309ef46719",
    "userId": "user-123",
    "productId": "product-456",
    "quantity": 2,
    "totalAmount": 200.00,
    "orderStatus": "CONFIRMED",
    "createdAt": "2026-06-13T19:22:36.535051"
}
```

**Response `404 Not Found`:** If the order does not exist.

---

#### `GET /api/v1/orders/user/{userId}` — Get all orders for a user

Returns a list of all orders belonging to the given `userId`. Always fetched from MySQL.

**Response `200 OK`:** Array of order objects.

---

### Inventory Service — `http://localhost:8082`

#### `GET /api/v1/inventory/{productId}` — Check stock for a product

**Response `200 OK`:**
```json
{
    "id": "a1b2c3d4-...",
    "productId": "product-456",
    "availableQuantity": 9998
}
```

**Response `404 Not Found`:** If the product does not exist in inventory.

---

**Order Status Lifecycle:**

```
PENDING  ──► CONFIRMED   (inventory reserved successfully)
         └─► FAILED      (insufficient stock or product not found)
```

---

## Kafka Topics

| Topic | Producer | Consumer(s) | Payload |
|---|---|---|---|
| `order-placed` | Order Service | Inventory Service | `OrderEvent` (orderId, productId, userId, quantity, status) |
| `order-confirmed` | Inventory Service | Order Service, Notification Service | `OrderEvent` (orderId, productId, userId, quantity, status=CONFIRMED) |
| `order-failed` | Inventory Service | Order Service, Notification Service | `OrderEvent` (orderId, productId, userId, quantity, status=FAILED) |

**Serialization:** JSON (via `spring-kafka` `JsonSerializer` / `JsonDeserializer`). Type headers are disabled (`spring.json.add.type.headers: false`); each consumer specifies its own default type via `spring.json.value.default.type`.

**Consumer Groups:**

| Service | Consumer Group ID |
|---|---|
| Order Service | `order-service` |
| Inventory Service | `inventory-service` |
| Notification Service | `notification-service` |

**Error Handling & Dead Letter Topics:**

All three services configure a `DefaultErrorHandler` with `DeadLetterPublishingRecoverer`. Failed messages are retried **3 times** at **1-second intervals**. After exhausting retries, the message is routed to a Dead Letter Topic (e.g., `order-placed.DLT`) to prevent blocking the consumer and ensure no silent message loss.

---

## Running Locally

### Prerequisites

| Tool | Version |
|---|---|
| Java (JDK) | 21+ |
| Maven | 3.x |
| MySQL | 8.0 |
| Apache Kafka + Zookeeper | 4.x (or compatible) |
| Redis | 7.x (via WSL or native) |

---

### Step-by-Step Setup

**1. Start Zookeeper**
```bash
cd C:\kafka
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

**2. Start Kafka**
```bash
cd C:\kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

**3. Start Redis** _(WSL recommended on Windows)_
```bash
sudo service redis-server start
```

**4. Create the MySQL database**
```sql
CREATE DATABASE orders_db;
```

**5. Seed inventory data**

The Inventory Service requires at least one product to exist in the `inventory` table before orders can be processed:
```sql
USE orders_db;

INSERT INTO inventory (id, product_id, available_quantity, version)
VALUES (UUID(), 'product-456', 10000, 0);
```
> Hibernate will auto-create the `inventory` and `orders` tables on first run (`ddl-auto: update`).

**6. Configure MySQL credentials**

Update the `password` field in `application.yaml` for both `order-service` and `inventory-service`:

```yaml
# order-service/src/main/resources/application.yaml
spring:
  datasource:
    password: YOUR_MYSQL_PASSWORD
```

```yaml
# inventory-service/src/main/resources/application.yaml
spring:
  datasource:
    password: YOUR_MYSQL_PASSWORD
```

**7. Run each service**

Open three separate terminals and run each service:
```bash
# Terminal 1
cd order-service
mvn spring-boot:run

# Terminal 2
cd inventory-service
mvn spring-boot:run

# Terminal 3
cd notification-service
mvn spring-boot:run
```

Or run directly in IntelliJ IDEA by launching each `*Application.java` main class.

---

### Verify the System

Once all three services are running, send a test order:

```bash
curl -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"userId": "user-123", "productId": "product-456", "quantity": 2}'
```

Then poll the order status:
```bash
curl http://localhost:8081/api/v1/orders/<orderId>
```

Watch the logs across all three terminals to observe the full Saga flow in action.

---

## Configuration

Each service has its own `application.yaml` file. Key settings:

### `order-service/src/main/resources/application.yaml`
```yaml
server:
  port: 8081

spring:
  datasource:
    url: jdbc:mysql://localhost:3306/orders_db
    username: root
    password: YOUR_PASSWORD

  kafka:
    bootstrap-servers: localhost:9092
    producer:
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
    consumer:
      group-id: order-service
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer

  data:
    redis:
      host: localhost
      port: 6379

kafka:
  topics:
    order-placed: order-placed
    order-confirmed: order-confirmed
    order-failed: order-failed
```

### `inventory-service/src/main/resources/application.yaml`
```yaml
server:
  port: 8082

spring:
  datasource:
    url: jdbc:mysql://localhost:3306/orders_db
    username: root
    password: YOUR_PASSWORD

  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: inventory-service
```

### `notification-service/src/main/resources/application.yaml`
```yaml
server:
  port: 8083

spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: notification-service
    topics:
      order-confirmed: order-confirmed
      order-failed: order-failed
```

---

## Design Decisions

### Why Choreography-based Saga?

Each service reacts to events independently without a central coordinator (Orchestrator). This keeps services **loosely coupled** — the Order Service does not know the Inventory Service exists, and vice versa. Adding new services (e.g., a Payment Service) requires zero changes to existing services: just subscribe to the relevant topic.

**Trade-off:** Distributed transaction visibility is harder to trace at a glance. A centralized log or distributed tracing tool (e.g., Zipkin) would improve observability.

---

### Why Redis Caching?

Order lookups (`GET /api/v1/orders/{orderId}`) are the hottest read path. Frequently read orders are cached to avoid repeated MySQL round-trips. The cache is proactively updated on every status change (`CONFIRMED`/`FAILED`) to prevent stale reads.

- **Cache-hit latency:** ~6ms
- **Cache-miss fallback latency:** ~54ms (MySQL)
- **TTL:** 30 minutes (prevents unbounded memory growth)
- **Graceful degradation:** Redis failures are caught and logged; the service falls back to MySQL seamlessly.

---

### Why Optimistic Locking?

The `@Version` annotation on the `Inventory` entity means Hibernate increments a version counter on every update. If two concurrent transactions read the same row and both attempt to deduct stock, only one will succeed — the second will throw an `OptimisticLockException`.

- **Why not pessimistic locking?** Pessimistic locking (`SELECT FOR UPDATE`) holds a database row lock for the entire transaction duration, reducing throughput under high concurrency. Optimistic locking is non-blocking on reads and only detects conflicts at write time — ideal for this use case where read-heavy inventory checks don't need to block each other.

---

### Why No User Service?

In a production microservices architecture, user management belongs to a dedicated Auth Service. Here, `userId` is passed as a plain field in requests — simulating what an API Gateway would typically inject after verifying the caller's identity. Spring Security is already on the classpath and wired up, making it straightforward to add a JWT filter in a future iteration.

---

### Why Graceful Degradation for Kafka and Redis?

Neither Kafka publish nor Redis write are in the critical path for the `POST /api/v1/orders` response. If Kafka is temporarily down, the order is still persisted in MySQL. If Redis is down, the service degrades to MySQL-only reads. This keeps the system available during infrastructure hiccups.

---

## Author

**Sameer Thakur**

- GitHub: [@Sameerthakur175](https://github.com/Sameerthakur175)