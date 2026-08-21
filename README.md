# 🚀 Social Media Platform - Microservices Architecture (Java 21, MySQL, Kafka, OpenFeign & React)

A decoupled, enterprise-grade social media platform built with **Java 21**, **Spring Boot 3.2.5**, **MySQL** (configured with password `Nandhini@24`), **Apache Kafka** (event-driven notification pipeline), **Spring Cloud OpenFeign** (synchronous inter-service RPC), **Spring Cloud Gateway**, **Eureka Discovery**, and a modern **React Frontend**.

---

## 🏛️ System Architecture

```mermaid
graph TD
    UI[React Frontend :5173] -->|HTTP REST| GW[API Gateway :8080]
    
    subgraph Service Discovery & Registry
        Eureka[Eureka Server :8761]
    end
    
    subgraph Microservices Architecture
        GW -->|/api/users, /api/auth| US[User Service :8081]
        GW -->|/api/posts| PS[Post Service :8082]
        GW -->|/api/likes| LS[Like Service :8083]
        GW -->|/api/comments| CS[Comment Service :8084]
        GW -->|/api/notifications| NS[Notification Service :8085]
        
        US -. Registers .-> Eureka
        PS -. Registers .-> Eureka
        LS -. Registers .-> Eureka
        CS -. Registers .-> Eureka
        NS -. Registers .-> Eureka
        
        PS -->|OpenFeign: Check User| US
        CS -->|OpenFeign: Check Post/User| PS
        LS -->|OpenFeign: Update Post Count| PS
        
        LS -->|Kafka: NotificationEvent| KAFKA[(Apache Kafka\nTopic: post-like-topic)]
        KAFKA -->|Kafka Consumer: @KafkaListener| NS
    end

    subgraph MySQL Databases (password: Nandhini@24)
        US --> DB1[(userdb)]
        PS --> DB2[(postdb)]
        LS --> DB3[(likedb)]
        CS --> DB4[(commentdb)]
        NS --> DB5[(notificationdb)]
    end
```

---

## 📡 Kafka vs OpenFeign Communication Paradigm

This project demonstrates both core microservice communication patterns:

| Communication Type | Technology | Flow | Why this is used |
| :--- | :--- | :--- | :--- |
| **Asynchronous (Event-Driven)** | **Apache Kafka** | `like-service` ➔ Kafka (`post-like-topic`) ➔ `notification-service` | **Decoupled & Non-blocking**: When a user likes a post, the like request should NOT wait for the notification to be generated or stored. `like-service` publishes a `LikeEvent` and immediately responds to the user. `notification-service` consumes the event in the background via `@KafkaListener`. If `notification-service` is temporarily down or slow, events remain queued in Kafka without data loss. |
| **Synchronous (Request-Response)** | **Spring Cloud OpenFeign** | `comment-service` ➔ `post-service`<br/>`like-service` ➔ `post-service`<br/>`post-service` ➔ `user-service` | **Immediate Data Consistency**: Operations like incrementing/decrementing post like/comment counters or validating author IDs require an immediate synchronous response before completing the transaction. OpenFeign declarative REST clients provide type-safe HTTP RPC calls across services with Eureka service discovery. |

---

## 🗄️ Services & Port Mapping

| Service | Port | Database | Primary Responsibility | Inter-Service Comms |
| :--- | :--- | :--- | :--- | :--- |
| **`eureka-server`** | `8761` | — | Service Registry & Discovery | — |
| **`api-gateway`** | `8080` | — | Centralized API Gateway & CORS | Load-balances to all microservices |
| **`user-service`** | `8081` | `userdb` | Profiles, registration, login, followers | Synchronous response to other services |
| **`post-service`** | `8082` | `postdb` | Create, list, delete posts & counters | OpenFeign to `user-service` |
| **`like-service`** | `8083` | `likedb` | Like/unlike posts & like queries | OpenFeign to `post-service`, **Kafka Producer** to `notification-service` |
| **`comment-service`** | `8084` | `commentdb` | Post comments & comment counters | OpenFeign to `post-service` & `user-service` |
| **`notification-service`** | `8085` | `notificationdb` | Real-time notifications for users | **Kafka Consumer** (`@KafkaListener`) |
| **`frontend`** | `5173` | — | Modern React User Interface | HTTP REST to API Gateway (`:8080`) |

---

## 🗄️ MySQL Database Setup

All services are configured in `application.properties` with:
- **Username**: `root`
- **Password**: `Nandhini@24`
- **URL**: `jdbc:mysql://localhost:3306/<db_name>?createDatabaseIfNotExist=true&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC`

### Run SQL Init Script:
You can execute `schema-mysql.sql` in MySQL Workbench or MySQL CLI:
```sql
CREATE DATABASE IF NOT EXISTS userdb;
CREATE DATABASE IF NOT EXISTS postdb;
CREATE DATABASE IF NOT EXISTS likedb;
CREATE DATABASE IF NOT EXISTS commentdb;
CREATE DATABASE IF NOT EXISTS notificationdb;
```

---

## ⚙️ Project Structure & Design Principles

1. **Java 21 & Spring Boot 3.2.5**: Modern Java features, records, pattern matching, and Spring Boot starters.
2. **Zero Security / JWT Overhead**: Simple, direct REST APIs without complex security filters or JWT token configurations.
3. **Jakarta Bean Validation**: Robust input validation on all request DTOs (`@NotBlank`, `@NotNull`, `@Size`, `@Email`, `@Valid`).
4. **Global Exception Handling**: Standardized `@RestControllerAdvice` in every service handling `MethodArgumentNotValidException`, `ResourceNotFoundException`, `DuplicateResourceException`, and `BadRequestException` returning uniform `ErrorResponse` objects.
5. **Strict Naming Conventions**:
   - `Controller` ➔ `Service` ➔ `Repository` ➔ `Entity` ➔ `DTO`
   - `application.properties` in every service.

---

## 🚀 How to Run the Project

### Prerequisites:
- **Java 21** (`java -version`)
- **Maven** (`mvn -version`)
- **MySQL Server** (running on port 3306 with password `Nandhini@24`)
- **Apache Kafka** (running on `localhost:9092`)
- **Node.js & npm** (for React frontend)

---

### Step 1: Start Apache Kafka (Optional/Recommended for Live Notifications)
If using Docker:
```bash
docker run -d --name zookeeper -p 2181:2181 confluentinc/cp-zookeeper:7.5.0
docker run -d --name kafka -p 9092:9092 --link zookeeper:zookeeper -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 confluentinc/cp-kafka:7.5.0
```

---

### Step 2: Start Microservices (In Order)

Open a separate terminal for each service:

```bash
# 1. Service Discovery (Port 8761)
cd eureka-server
mvn spring-boot:run

# 2. API Gateway (Port 8080)
cd api-gateway
mvn spring-boot:run

# 3. User Service (Port 8081)
cd user-service
mvn spring-boot:run

# 4. Post Service (Port 8082)
cd post-service
mvn spring-boot:run

# 5. Like Service (Port 8083)
cd like-service
mvn spring-boot:run

# 6. Comment Service (Port 8084)
cd comment-service
mvn spring-boot:run

# 7. Notification Service (Port 8085)
cd notification-service
mvn spring-boot:run
```

---

### Step 3: Start the React Frontend

```bash
cd frontend
npm install
npm run dev
```

Open your browser at **`http://localhost:5173`**.

---

## 🌐 API Gateway Endpoints (`http://localhost:8080`)

### 1. User Service (`/api/auth` & `/api/users`)
- `POST /api/auth/register` - Register a new user
- `POST /api/auth/login` - Authenticate user
- `GET /api/users` - Get all users
- `GET /api/users/{id}` - Get user by ID
- `GET /api/users/username/{username}` - Get user by username
- `GET /api/users/search?query=...` - Search users by query
- `PUT /api/users/{id}/profile` - Update user bio / avatar
- `POST /api/users/{id}/follow?followerId={id}` - Follow a user
- `DELETE /api/users/{id}/follow?followerId={id}` - Unfollow a user
- `GET /api/users/{id}/followers` - Get followers list
- `GET /api/users/{id}/following` - Get following list

### 2. Post Service (`/api/posts`)
- `POST /api/posts` - Create post (`{ "userId": 1, "username": "alex", "content": "Hello World", "imageUrl": "..." }`)
- `GET /api/posts` - Get all posts (newest first)
- `GET /api/posts/{id}` - Get post by ID
- `GET /api/posts/user/{userId}` - Get all posts by a specific user
- `PUT /api/posts/{id}` - Update post content
- `DELETE /api/posts/{id}` - Delete post

### 3. Like Service (`/api/likes`)
- `POST /api/likes` - Like a post (`{ "postId": 1, "userId": 2, "username": "sarah", "postAuthorId": 1 }`)
  - *Calls Post Service via OpenFeign to increment count*
  - *Emits Kafka LikeEvent to `post-like-topic` for Notification Service*
- `DELETE /api/likes?postId={id}&userId={id}` - Unlike a post
- `GET /api/likes/post/{postId}/status?userId={id}` - Check if user liked post & get total like count
- `GET /api/likes/post/{postId}` - Get list of users who liked the post

### 4. Comment Service (`/api/comments`)
- `POST /api/comments` - Add a comment (`{ "postId": 1, "userId": 2, "username": "sarah", "content": "Nice post!", "postAuthorId": 1 }`)
  - *Calls Post Service via OpenFeign to increment comment count*
- `GET /api/comments/post/{postId}` - Get comments for a post
- `GET /api/comments/post/{postId}/count` - Get comment count
- `DELETE /api/comments/{id}` - Delete comment

### 5. Notification Service (`/api/notifications`)
- `GET /api/notifications/user/{userId}` - Get user notifications (generated via Kafka events)
- `GET /api/notifications/user/{userId}/unread-count` - Get unread notification count
- `PUT /api/notifications/{id}/read` - Mark notification as read
- `PUT /api/notifications/user/{userId}/read-all` - Mark all user notifications as read
- `DELETE /api/notifications/{id}` - Delete notification
