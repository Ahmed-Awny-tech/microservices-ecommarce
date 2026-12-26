# E-Commerce Microservices Platform

A distributed e-commerce backend built with **Java 17**, **Spring Boot 3.1**, and **Spring Cloud 2022.0.3**. The platform demonstrates modern microservices architecture patterns including service discovery, API gateway routing, stateless JWT authentication, distributed Snowflake-style unique ID generation, **CQRS**, **Event Sourcing**, **Apache Kafka** event publishing, and polyglot persistence (**PostgreSQL** + **MongoDB**).

> **Note on current scope:** This repository contains five standalone Maven microservices (no parent aggregator `pom.xml` or root `docker-compose.yml` is currently included). Some areas—such as the Product read/query side, Elasticsearch indexing, and Kafka consumers—are partially wired or planned for future iterations. See [Current Status & Known Caveats](#current-status--known-caveats) for exact implementation details.

---

## Table of Contents

- [Project Brief](#project-brief)
- [Features](#features)
- [Topics & Architectural Patterns Covered](#topics--architectural-patterns-covered)
- [System Architecture](#system-architecture)
  - [High-Level Architecture](#high-level-architecture)
  - [Key Request Flows](#key-request-flows)
- [Microservices Overview](#microservices-overview)
- [Service Deep Dives](#service-deep-dives)
  - [1. Service Registry (`serviceregistry`)](#1-service-registry-serviceregistry)
  - [2. API Gateway (`apigateway`)](#2-api-gateway-apigateway)
  - [3. Unique ID Generator (`id.generator`)](#3-unique-id-generator-idgenerator)
  - [4. Accounts Service (`accounts`)](#4-accounts-service-accounts)
  - [5. Products Service (`products`)](#5-products-service-products)
- [API Reference](#api-reference)
- [Data Models & Storage](#data-models--storage)
- [Tech Stack & Dependencies](#tech-stack--dependencies)
- [Project Structure](#project-structure)
- [Configuration & Environment Variables](#configuration--environment-variables)
- [Build & Run](#build--run)
- [Current Status & Known Caveats](#current-status--known-caveats)
- [Roadmap / Suggested Next Steps](#roadmap--suggested-next-steps)

---

## Project Brief

This project models the backend foundation of a scalable e-commerce platform decomposed into independently deployable Spring Boot microservices:

- **Infrastructure Services** handle service registration/discovery (**Netflix Eureka**) and single-entry-point edge routing (**Spring Cloud Gateway**).
- **Platform Utility Service** generates globally unique, roughly time-sortable 64-bit numeric IDs (**Snowflake-style Ticket Server**) so distributed services do not depend on centralized database auto-increment sequences.
- **Business Domain Services** handle:
  - **Accounts**: User registration, login with JWT tokens, profile management, and shipping/billing addresses stored in **PostgreSQL**.
  - **Products**: Product catalog commands implemented with **CQRS** and **Event Sourcing**, persisting domain events to a **MongoDB** event store and publishing them to **Apache Kafka**.

---

## Features

- **Centralized Service Discovery**: All services register with Eureka and resolve peers dynamically using logical service names (`ACCOUNT-SERVICE`, `PRODUCT-SERVICE`, `ID-GENERATOR-SERVICE`).
- **Single Edge Entry Point**: Spring Cloud Gateway routes external HTTP requests under `/api/**` to load-balanced downstream service instances (`lb://...`).
- **Distributed 64-bit ID Generation**: Dedicated Snowflake-inspired service producing `long` IDs based on timestamp, MAC-derived node ID, and per-millisecond sequence counter.
- **Stateless JWT Authentication**: BCrypt password hashing, Spring Security stateless filter chain, custom `OncePerRequestFilter` bearer token validation, HS256-signed JWTs (`jjwt 0.11.5`), and JSON 401 responses via `AuthEntryPointJwt`.
- **User Profile & Address Management**: Authenticated users can create, retrieve, and update profiles and manage multiple typed addresses (`Home`, `Office`, `Other`) with default-address flags and MapStruct DTO mapping.
- **CQRS Command Dispatch & Event Sourcing (Products)**: Product writes go through a command dispatcher, handler, and `ProductAggregate` (`AggregateRoot`). Domain events are versioned with optimistic concurrency checks, saved to MongoDB (`eventStore`), and published to Kafka topics.
- **Multiple Inter-Service HTTP Patterns**: Demonstrates both client-side load-balanced `RestTemplate` (`@LoadBalanced` in `accounts`) and declarative **Spring Cloud OpenFeign** (`@FeignClient` in `products`).
- **Observability & Container Readiness**: Spring Boot Actuator included in gateway, accounts, products, and ID generator services; every service ships with a `Dockerfile` (`openjdk:17-oracle`).

---

## Topics & Architectural Patterns Covered

| Topic / Pattern | Where It Appears |
|---|---|
| **Microservices Decomposition** | 5 independent Spring Boot projects with separate build lifecycles and Dockerfiles |
| **Service Discovery (Registry)** | `serviceregistry` (Netflix Eureka Server) + Eureka clients across services |
| **API Gateway & Load Balancing** | `apigateway` (Spring Cloud Gateway / WebFlux) with `lb://` route URIs |
| **Distributed Unique ID Generation** | `id.generator` implementing a 64-bit Snowflake-style ID structure |
| **Authentication & Authorization** | `accounts`: Spring Security 6, stateless sessions, BCrypt, JWT (HS256), `Role`/`ERole` entities |
| **Inter-Service Communication** | `@LoadBalanced RestTemplate` (`accounts` → `id.generator`) and OpenFeign (`products` → `id.generator`) |
| **Polyglot Persistence** | PostgreSQL + Spring Data JPA (`accounts`) and MongoDB + Spring Data MongoDB (`products`) |
| **CQRS (Command Side)** | `ProductCommandController` → `ProductCommandDispatcher` → `ProductCommandHandler` |
| **Event Sourcing & Optimistic Locking** | `AggregateRoot`, `ProductAggregate`, `EventSourcingHandler`, `ProductEventStore`, `EventModel` (`version` check) |
| **Event-Driven Architecture** | Spring Kafka producer (`AccountEventProducer`) publishing events to topic per event simple name |
| **DTO Mapping & Validation** | MapStruct (`AddressMapper`), Lombok, Jakarta Bean Validation (`@Valid`, `@Email`, `@NotNull`, `@Size`) |
| **Containerization** | Per-service `Dockerfile`s and bash `entrypoint.sh` scripts for environment variable propagation |
| **Health & Diagnostics** | `spring-boot-starter-actuator` across core services |

---

## System Architecture

### High-Level Architecture

```mermaid
flowchart TB
    Client["Client / Frontend / API Consumer"]

    subgraph Edge["Edge & Discovery Layer"]
        GW["API Gateway<br/>(API-GATEWAY-SERVICE :8084)<br/>Spring Cloud Gateway"]
        EUR["Service Registry<br/>(REGISTRY-SERVICE :8761)<br/>Netflix Eureka Server"]
    end

    subgraph Services["Domain & Platform Microservices"]
        ACC["Accounts Service<br/>(ACCOUNT-SERVICE :8081)<br/>Spring Security + JWT + JPA"]
        PROD["Products Service<br/>(PRODUCT-SERVICE :8083)<br/>CQRS + Event Sourcing"]
        IDG["ID Generator Service<br/>(ID-GENERATOR-SERVICE :8082)<br/>Snowflake 64-bit IDs"]
    end

    subgraph Infra["Data & Messaging Infrastructure"]
        PG[("PostgreSQL<br/>users, roles, user_roles,<br/>users_profile, addresses")]
        MDB[("MongoDB<br/>eventStore, products")]
        KAFKA[["Apache Kafka<br/>kafka:9092<br/>ProductCreatedEvent / ProductUpdateEvent"]]
        ES[("Elasticsearch<br/>(dependency added,<br/>not yet wired)")]
    end

    Client -->|"HTTP /api/**"| GW

    GW -->|"/api/users/**"| ACC
    GW -->|"/api/products/**"| PROD
    GW -->|"/api/id"| IDG

    GW -.->|"Discover & Register"| EUR
    ACC -.->|"Discover & Register"| EUR
    PROD -.->|"Discover & Register"| EUR
    IDG -.->|"Discover & Register"| EUR

    ACC -->|"RestTemplate (lb://)"| IDG
    PROD -->|"OpenFeign"| IDG

    ACC --> PG
    PROD --> MDB
    PROD -->|"Produce Events"| KAFKA
    PROD -.->|"Planned Query Index"| ES
```

### Key Request Flows

#### 1. User Registration & Authentication

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as API Gateway (:8084)
    participant ACC as Accounts Service (:8081)
    participant IDG as ID Generator (:8082)
    participant PG as PostgreSQL

    C->>GW: POST /api/users/auth/register {email, password}
    GW->>ACC: Forward to ACCOUNT-SERVICE
    ACC->>IDG: GET lb://ID-GENERATOR-SERVICE/api/id
    IDG-->>ACC: 64-bit long ID
    ACC->>PG: Save User (BCrypt hashed password)
    PG-->>ACC: Saved User
    ACC-->>C: 200 OK {"message": "User Registration Completed!"}

    C->>GW: POST /api/users/auth/login {email, password}
    GW->>ACC: Forward to ACCOUNT-SERVICE
    ACC->>PG: Load User by email & verify BCrypt hash
    PG-->>ACC: User details
    ACC-->>C: 200 OK {"token": "<JWT>", "type": "Bearer"}
```

#### 2. Product Command & Event Sourcing Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as API Gateway (:8084)
    participant PC as ProductCommandController
    participant IDG as ID Generator (:8082)
    participant DISP as ProductCommandDispatcher
    participant HAND as ProductCommandHandler
    participant ESH as EventSourcingHandler
    participant ES as ProductEventStore
    participant MDB as MongoDB (eventStore)
    participant K as Kafka (kafka:9092)

    C->>GW: POST /api/products {name, quantity, price, description}
    GW->>PC: Forward to PRODUCT-SERVICE
    PC->>IDG: Feign GET /api/id
    IDG-->>PC: productId (long)
    PC->>DISP: send(CreateProductCommand)
    DISP->>HAND: handle(command)
    HAND->>HAND: new ProductAggregate(command) -> raise ProductCreatedEvent
    HAND->>ESH: save(aggregate)
    ESH->>ES: saveEvent(aggregateId, changes, expectedVersion)
    ES->>MDB: Check latest version & save EventModel (with new UID)
    ES->>K: Produce to topic "ProductCreatedEvent"
    PC-->>C: 201 Created {"message": "Product Created Successfully!"}
```

---

## Microservices Overview

| Directory | Eureka Service ID | Port | Spring Boot | Key Role | Persistence / Messaging |
|---|---|---|---|---|---|
| `serviceregistry` | `REGISTRY-SERVICE` | `8761` | `3.1.1` | Netflix Eureka Server for service registration & discovery | In-memory registry |
| `apigateway` | `API-GATEWAY-SERVICE` | `8084` | `3.1.1` | Reactive Spring Cloud Gateway (WebFlux) routing external traffic | Stateless |
| `id.generator` | `ID-GENERATOR-SERVICE` | `8082` | `3.1.0` | Distributed Snowflake-style 64-bit unique ID generator | Stateless (MAC + clock) |
| `accounts` | `ACCOUNT-SERVICE` | `8081` | `3.1.0` | Auth (JWT), user profiles, and addresses | PostgreSQL (JPA/Hibernate) |
| `products` | `PRODUCT-SERVICE` | `8083` | `3.1.1` | Product command service with CQRS & Event Sourcing | MongoDB + Apache Kafka |

> All services target **Java 17** and **Spring Cloud 2022.0.3**.

---

## Service Deep Dives

### 1. Service Registry (`serviceregistry`)

- **Entry point:** `ServiceregistryApplication` annotated with `@EnableEurekaServer`.
- **Configuration:** Runs on port `8761` with `eureka.client.registerWithEureka: false` and `fetchRegistry: false` so it acts purely as the standalone server.
- **Dashboard:** Available at `http://localhost:8761/` when running locally.

### 2. API Gateway (`apigateway`)

- Built on **Spring Cloud Gateway** (`spring-boot-starter-webflux` + `spring-cloud-starter-gateway`).
- Dynamically resolves target instances from Eureka (`http://serviceregistry:8761/eureka`) using `lb://` URIs.
- Configured routes in `apigateway/src/main/resources/application.yml`:

| Route ID | Predicate | Target URI |
|---|---|---|
| `ACCOUNT-SERVICE` | `Path=/api/users/**` | `lb://ACCOUNT-SERVICE` |
| `ID-GENERATOR-SERVICE` | `Path=/api/id` | `lb://ID-GENERATOR-SERVICE` |
| `PRODUCT-SERVICE` | `Path=/api/products/**` | `lb://PRODUCT-SERVICE` |

### 3. Unique ID Generator (`id.generator`)

A Snowflake-inspired ticket server generating 64-bit signed `long` IDs without database coordination:

| Section | Bits | Description |
|---|---:|---|
| Sign Bit | `1` | Always `0` to keep generated IDs positive |
| Timestamp | `41` | Milliseconds elapsed since `EPOCH_START` (`1687034278`) |
| Node / Machine ID | `10` | Derived by hashing concatenated network interface MAC addresses (falls back to `SecureRandom` on `SocketException`) |
| Sequence | `12` | Per-millisecond sequence counter supporting up to 4,096 IDs/ms per node |

- **Constants:** Defined in `com.ecommerce.id.generator.common.Constants`.
- **Exceptions:** `ClockMovedBackException` (protects ordering against clock drift) and `OutOfBoundNodeIdException` (validates node ID bounds).
- **Thread safety:** `UniqueIdService.generateId()` is `synchronized` with `volatile` `currentSequence` and `lastTimestamp`.
- **See also:** [id.generator/README.md](id.generator/README.md) for the service's original design notes.

### 4. Accounts Service (`accounts`)

Organized into two sub-domains: `auth` and `users`.

- **Authentication (`auth`):**
  - `UserAuthenticationController` (`/api/users/auth`): registration & login endpoints.
  - `WebSecurityConfig`: disables CSRF, enforces `SessionCreationPolicy.STATELESS`, uses `BCryptPasswordEncoder` and `DaoAuthenticationProvider`, registers `BasicAuthenticationFilter` before `UsernamePasswordAuthenticationFilter`.
  - Public paths: `/api/users/auth/register`, `/api/users/auth/login`, `/error`, `/actuators/**` (note typo—see caveats). All other paths require a valid `Authorization: Bearer <token>` header.
  - `JwtHelper`: signs/verifies HS256 JWT tokens containing the user's email as `subject`. Expiration is configured via `jwt.jwtExpirationMs` (`8640000` ms = 2.4 hours).
  - `AuthEntryPointJwt`: returns structured JSON `401 Unauthorized` responses.
  - `UniqueIdGeneratorService`: calls `lb://ID-GENERATOR-SERVICE/api/id` via `@LoadBalanced RestTemplate`.
- **Users (`users`):**
  - `ProfileController` (`/api/users/me`): create, retrieve, and update the authenticated user's profile (`UserProfile`).
  - `AddressController` (`/api/users/address`): create and list addresses (`Address`) linked to the user's profile.
  - `AddressMapper`: MapStruct mapper converting `List<Address>` → `List<AddressResponse>`.
  - `ProfileNotFoundException`: raised when updating a nonexistent profile or adding an address before creating a profile.

### 5. Products Service (`products`)

Implements the **write (command) side** of a CQRS + Event Sourcing architecture:

- **Command Layer:**
  - `ProductCommandController` (`/api/products`): accepts `CreateProductCommand` (`POST`) and `UpdateProductCommand` (`PUT /{id}`).
  - `ProductCommandDispatcher`: in-memory router mapping command classes to single `CommandHandlerMethod` handlers (registered in `ProductsApplication`'s `@PostConstruct`).
  - `ProductCommandHandler`: executes commands against `ProductAggregate` and delegates persistence to `EventSourcingHandler`.
- **Domain / Aggregate Layer:**
  - `AggregateRoot`: tracks `id`, `version` (initialized to `-1`), and uncommitted `BaseEvent` changes; invokes `apply(...)` methods via reflection.
  - `ProductAggregate`: raises `ProductCreatedEvent` and `ProductUpdateEvent`.
- **Event Store & Messaging Layer:**
  - `EventSourcingHandler`: saves uncommitted aggregate events, rehydrates aggregates by replaying stored events, and provides a `republishEvents()` helper.
  - `ProductEventStore`: performs optimistic concurrency checks (`expectedVersion` vs latest stored version, throwing `ConcurrencyException`), persists `EventModel` documents in MongoDB (`eventStore` collection) with unique IDs from `GenerateUID` (OpenFeign client for `ID-GENERATOR-SERVICE`), and publishes each event to Kafka.
  - `AccountEventProducer` (implements `EventProducer`): sends events via `KafkaTemplate<String, Object>` to a topic matching `event.getClass().getSimpleName()` (`ProductCreatedEvent`, `ProductUpdateEvent`), serialized as JSON (`JsonSerializer`).

---

## API Reference

All endpoints below are shown as exposed through the **API Gateway** (`http://localhost:8084`).

### ID Generator (`/api/id`)

| Method | Endpoint | Auth | Response |
|---|---|---|---|
| `GET` | `/api/id` | Public | Raw `long` (e.g., `7069005281300054016`) |

> Note: `id.generator/README.md` documents a JSON object `{"id": ...}`, whereas `GenerateUniqueIdController.getId()` currently returns a primitive `long`.

### Accounts — Auth (`/api/users/auth`)

| Method | Endpoint | Auth | Request Body | Response |
|---|---|---|---|---|
| `POST` | `/api/users/auth/register` | Public | `{ "email": "...", "password": "..." }` | `200 OK` `{ "message": "User Registration Completed!" }` |
| `POST` | `/api/users/auth/login` | Public | `{ "email": "...", "password": "..." }` | `200 OK` `{ "token": "<jwt>", "type": "Bearer" }` |

### Accounts — Profile (`/api/users/me`)

Requires header: `Authorization: Bearer <token>`

| Method | Endpoint | Request Body | Response |
|---|---|---|---|
| `POST` | `/api/users/me` | `{ "first_name": "...", "last_name": "..." }` | `ProfileResponse`: `{ "id", "email", "first_name", "last_name" }` |
| `GET` | `/api/users/me` | — | `ProfileResponse` (empty object fields if profile not created yet) |
| `PUT` | `/api/users/me/{id}` | `{ "first_name": "...", "last_name": "..." }` | Updated `ProfileResponse` |

### Accounts — Addresses (`/api/users/address`)

Requires header: `Authorization: Bearer <token>`

| Method | Endpoint | Request Body | Response |
|---|---|---|---|
| `POST` | `/api/users/address` | `AddressRequest` (below) | `AddressResponse` (same fields + `id`) |
| `GET` | `/api/users/address` | — | `List<AddressResponse>` |

`AddressRequest` example:

```json
{
  "address_field1": "123 Main Street",
  "address_field2": "Apt 4B",
  "city": "Cairo",
  "country": "Egypt",
  "pinCode": "11511",
  "addressType": "Home",
  "defaultAddress": true
}
```

Valid `addressType` enum values: `Home`, `Office`, `Other`.

### Products (`/api/products`)

| Method | Endpoint | Request Body | Response |
|---|---|---|---|
| `POST` | `/api/products` | `{ "name": "...", "quantity": 10, "price": 99.99, "description": "..." }` | `201 Created` `{ "message": "Product Created Successfully!" }` |
| `PUT` | `/api/products/{id}` | `{ "name": "...", "quantity": 20, "price": 89.99, "description": "..." }` | `202 Accepted` `{ "message": "Product Updated Successfully!" }` |

---

## Data Models & Storage

### PostgreSQL (`accounts`)

| Table | Entity | Key Columns / Relations |
|---|---|---|
| `users` | `User` | `id` (PK, Snowflake `long`), `email` (unique, max 128), `password` (BCrypt), `roles` (`@ManyToMany` eager) |
| `roles` | `Role` | `id` (PK), `name` (`ERole`: `ROLE_ADMIN`, `ROLE_MODERATOR`, `ROLE_USER`) |
| `user_roles` | Join table | `user_id` → `users.id`, `role_id` → `roles.id` |
| `users_profile` | `UserProfile` | `id` (PK, Snowflake `long`), `firstName`, `lastName`, `user` (`@OneToOne`, cascade all) |
| `addresses` | `Address` | `id` (PK, Snowflake `long`), `address_field1`, `address_field2`, `city`, `country`, `pinCode`, `addressType`, `isDefaultAddress`, `users_profile_id` (`@ManyToOne`) |

### MongoDB (`products`)

| Collection | Document | Key Fields |
|---|---|---|
| `eventStore` | `EventModel` | `id` (PK, Snowflake `long`), `timestamp`, `aggregateIdentifier`, `aggregateType`, `version`, `eventType`, `baseEvent` |
| `products` | `Products` | `id` (PK, `long`), `name`, `quantity`, `price`, `description` *(read model defined, projection consumer not yet implemented)* |

### Kafka Topics (`products`)

| Topic | Payload Class | Fields |
|---|---|---|
| `ProductCreatedEvent` | `ProductCreatedEvent` | `id`, `version`, `name`, `quantity`, `price`, `description` |
| `ProductUpdateEvent` | `ProductUpdateEvent` | `id`, `version`, `name`, `quantity`, `price`, `description` |

---

## Tech Stack & Dependencies

| Category | Technology / Library | Version / Notes |
|---|---|---|
| **Language** | Java | `17` |
| **Framework** | Spring Boot | `3.1.0` (`accounts`, `id.generator`), `3.1.1` (`serviceregistry`, `apigateway`, `products`) |
| **Cloud** | Spring Cloud | `2022.0.3` (Netflix Eureka, Gateway, OpenFeign, LoadBalancer) |
| **Security** | Spring Security + JJWT (`jjwt-api/impl/jackson`) | `0.11.5` (HS256, BCrypt) |
| **Relational DB** | PostgreSQL + Spring Data JPA / Hibernate | `org.postgresql:postgresql` |
| **NoSQL DB** | MongoDB + Spring Data MongoDB | Event store & product document model |
| **Search (Declared)** | Spring Data Elasticsearch | Dependency in `products/pom.xml` (not yet implemented) |
| **Messaging** | Apache Kafka (`spring-kafka`) | JSON value serialization |
| **Mapping & Boilerplate** | MapStruct (`1.5.3.Final`), Lombok (`1.18.24`) | With `lombok-mapstruct-binding` (`0.2.0`) |
| **Validation** | Hibernate Validator / Jakarta Validation | Request payload validation |
| **Observability** | Spring Boot Actuator | Gateway, Accounts, Products, ID Generator |
| **Build Tool** | Apache Maven (`mvnw` wrapper per service) | Independent builds per microservice |
| **Containerization** | Docker | Base image: `openjdk:17-oracle` |

---

## Project Structure

```text
microservices-Ecommarce/
├── serviceregistry/                 # Netflix Eureka Server (:8761)
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/main/
│       ├── java/.../ServiceregistryApplication.java
│       └── resources/application.yml
│
├── apigateway/                      # Spring Cloud Gateway (:8084)
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/main/
│       ├── java/.../ApigatewayApplication.java
│       └── resources/application.yml
│
├── id.generator/                    # Snowflake-style ID Generator (:8082)
│   ├── Dockerfile
│   ├── README.md
│   ├── pom.xml
│   └── src/main/
│       ├── java/.../id/generator/
│       │   ├── common/Constants.java
│       │   ├── controller/GenerateUniqueIdController.java
│       │   ├── exceptions/ (ClockMovedBackException, OutOfBoundNodeIdException)
│       │   ├── service/UniqueIdService.java
│       │   └── util/NodeIdGenerator.java
│       └── resources/application.yml
│
├── accounts/                        # Auth, Profiles & Addresses (:8081)
│   ├── Dockerfile
│   ├── entrypoint.sh
│   ├── pom.xml
│   └── src/main/
│       ├── java/.../accounts/
│       │   ├── auth/                # JWT, Spring Security, User/Role models & auth endpoints
│       │   └── users/               # Profile & Address controllers, services, DTOs, MapStruct
│       └── resources/application.yml
│
└── products/                        # CQRS & Event-Sourced Products (:8083)
    ├── Dockerfile
    ├── entrypoint.sh
    ├── pom.xml
    └── src/main/
        ├── java/.../products/
        │   ├── aggregates/          # AggregateRoot, ProductAggregate
        │   ├── commands/            # Commands, Dispatcher, Handler
        │   ├── controllers/         # ProductCommandController
        │   ├── dto/                 # Message, MessageResponse
        │   ├── events/              # Events, EventStore, ProductEventStore, EventSourcingHandler
        │   ├── exceptions/          # AggregateNotFoundException, ConcurrencyException
        │   ├── models/              # EventModel, Products
        │   ├── repositories/        # EventStoreRepository, ProductRepository
        │   └── utils/               # AccountEventProducer, GenerateUID (OpenFeign)
        └── resources/application.yml
```

---

## Configuration & Environment Variables

| Service | Variable / Property | Purpose / Default in `application.yml` |
|---|---|---|
| `accounts` | `DATABASE_URL` | **Required.** PostgreSQL JDBC URL (e.g., `jdbc:postgresql://localhost:5432/accounts`) |
| `accounts` | `REGISTRY_SERVICE_URL` | **Required.** Eureka URL (e.g., `http://localhost:8761/eureka`) |
| `accounts` | `spring.datasource.username` / `password` | Defaults to `postgres` / `postgres` |
| `accounts` | `jwt.secret` / `jwt.jwtExpirationMs` | Base64 HS256 signing key & expiration (`8640000` ms = 2.4h) |
| `accounts` | `unique_id.uri` | `lb://ID-GENERATOR-SERVICE/api/id` |
| `products` | `PRODUCT_DATABASE_URL` | **Required.** MongoDB URI (e.g., `mongodb://localhost:27017/products`) |
| `products` | `REGISTRY_SERVICE_URL` | **Required.** Eureka URL (e.g., `http://localhost:8761/eureka`) |
| `products` | `spring.kafka.producer.bootstrap-servers` | Hardcoded to `kafka:9092` |
| `apigateway` | `eureka.client.service-url.defaultZone` | Hardcoded to `http://serviceregistry:8761/eureka` |
| `id.generator` | `eureka.client.service-url.defaultZone` | Hardcoded to `http://serviceregistry:8761/eureka` |
| `serviceregistry` | `eureka.instance.hostname` | `localhost` |

---

## Build & Run

### Prerequisites

- **Java 17**
- **Maven** (or use the included `./mvnw` / `mvnw.cmd` in each service)
- **PostgreSQL** (for `accounts`)
- **MongoDB** (for `products`)
- **Apache Kafka** reachable at `kafka:9092` (for `products`, or override via `SPRING_KAFKA_PRODUCER_BOOTSTRAP_SERVERS`)
- **Docker** (optional, for building container images)

### 1. Build JARs

Run inside each service directory (`serviceregistry`, `apigateway`, `id.generator`, `accounts`, `products`):

```bash
./mvnw clean package -DskipTests
```

On Windows PowerShell:

```powershell
.\mvnw.cmd clean package -DskipTests
```

### 2. Recommended Startup Order

1. Start external infrastructure: **PostgreSQL**, **MongoDB**, and **Kafka** (plus Zookeeper if required by your Kafka setup).
2. Start **`serviceregistry`** (`:8761`) and wait for it to come up.
3. Start **`id.generator`** (`:8082`).
4. Start **`accounts`** (`:8081`) with `DATABASE_URL` and `REGISTRY_SERVICE_URL`.
5. Start **`products`** (`:8083`) with `PRODUCT_DATABASE_URL` and `REGISTRY_SERVICE_URL`.
6. Start **`apigateway`** (`:8084`).

Example Docker build & run (on a shared Docker network such as `ecommerce-net`, matching the hostnames `serviceregistry` and `kafka` used in `application.yml`):

```bash
docker network create ecommerce-net

docker build -t ecommerce-registry ./serviceregistry
docker build -t ecommerce-idgen ./id.generator
docker build -t ecommerce-accounts ./accounts
docker build -t ecommerce-products ./products
docker build -t ecommerce-gateway ./apigateway

docker run -d --name serviceregistry --network ecommerce-net -p 8761:8761 ecommerce-registry
docker run -d --name id-generator --network ecommerce-net -p 8082:8082 ecommerce-idgen
docker run -d --name accounts --network ecommerce-net -p 8081:8081 \
  -e DATABASE_URL="jdbc:postgresql://postgres:5432/accounts" \
  -e REGISTRY_SERVICE_URL="http://serviceregistry:8761/eureka" \
  ecommerce-accounts
docker run -d --name products --network ecommerce-net -p 8083:8083 \
  -e PRODUCT_DATABASE_URL="mongodb://mongodb:27017/products" \
  -e REGISTRY_SERVICE_URL="http://serviceregistry:8761/eureka" \
  ecommerce-products
docker run -d --name apigateway --network ecommerce-net -p 8084:8084 ecommerce-gateway
```

---

## Current Status & Known Caveats

The following details were identified directly in the current codebase and are useful to keep in mind before running or extending the platform:

1. **Products Read Side Not Yet Implemented**: Only the command/write side is implemented. `Products` / `ProductRepository` and the `spring-boot-starter-data-elasticsearch` dependency exist, but there are no query controllers, Kafka consumers, or Elasticsearch indexing logic yet.
2. **Product Update Command Bug**: `ProductCommandHandler.handle(UpdateProductCommand)` loads the aggregate via `eventSourcingHandler.getById(command.getId())` and saves it without calling `aggregate.updateProduct(command)` first.
3. **Aggregate Replay Flag**: `AggregateRoot.replayEvents(...)` calls `applyChange(event, true)` instead of `applyChange(event, false)`, which re-queues replayed historical events as uncommitted changes.
4. **Template Naming Leftovers in `products`**: `AccountEventProducer` is named for accounts rather than products, and `ProductEventStore` throws `"Incorrect Account id provided!"` when an aggregate stream is missing.
5. **ID Generator Bitwise & Response Quirks**:
   - `GET /api/id` returns a raw `long`, not `{ "id": ... }` as documented in `id.generator/README.md`.
   - `EPOCH_START` (`1687034278`) is in seconds while `Instant.now().toEpochMilli()` returns milliseconds.
   - `maxSequenceVal` and `maxNodeVal` are computed as `2^N` instead of `2^N - 1` (affecting bitmasking), and `if (currentSequence != 0)` waits for the next millisecond instead of `if (currentSequence == 0)`.
6. **Accounts Security & Development Defaults**:
   - `spring.jpa.hibernate.ddl-auto: create-drop` recreates tables on every restart.
   - `jwt.secret` is hardcoded in `accounts/src/main/resources/application.yml` (should be externalized via environment variable).
   - `WebSecurityConfig` permits `/actuators/**` instead of Spring Boot's default `/actuator/**`.
   - `ProfileService.updateProfile(id, ...)` does not verify that the profile belongs to the authenticated user.
   - `accounts/pom.xml` sets `maven-compiler-plugin` `<source>`/`<target>` to `1.8` while `<java.version>` is `17`.
   - `Role`/`ERole` entities exist, but registration does not yet assign default roles.
7. **Gateway Security & Hardcoded DNS**: `apigateway` and `id.generator` point to `http://serviceregistry:8761/eureka` (requiring overrides when running outside Docker), and JWT validation is performed in `accounts` rather than centrally at the gateway.
8. **Testing**: Only default Spring Boot `contextLoads()` smoke test classes are present across services.

---

## Roadmap / Suggested Next Steps

- Add a root `docker-compose.yml` bundling PostgreSQL, MongoDB, Kafka, and all 5 services with externalized environment variables.
- Fix the `ProductCommandHandler` update flow, `AggregateRoot.replayEvents` flag, and `UniqueIdService` bitwise logic (with unit tests).
- Implement the **Products Query Service** (Kafka consumers projecting events into MongoDB `products` and Elasticsearch).
- Centralize JWT validation in `apigateway` and externalize `jwt.secret` and credentials.
- Add **Order**, **Cart**, **Inventory**, and **Payment** microservices using Saga/outbox patterns over Kafka.
- Add **Spring Cloud Config Server** for centralized configuration and **Resilience4j** circuit breakers for inter-service calls.
- Add **Distributed Tracing** (Micrometer Tracing / Zipkin or OpenTelemetry) and **OpenAPI / Swagger** documentation.
- Expand unit and integration tests (Testcontainers for PostgreSQL, MongoDB, and Kafka).
