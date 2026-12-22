# SentinelGate

[![CI](https://github.com/kivanc-taskiran/SentinelGate/actions/workflows/ci.yml/badge.svg)](https://github.com/kivanc-taskiran/SentinelGate/actions/workflows/ci.yml)
[![Java 21](https://img.shields.io/badge/Java-21%20LTS-007396?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5.16-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Tests](https://img.shields.io/badge/JUnit%205-24%20passing-22c55e?logo=junit5&logoColor=white)](#testing--verification)
[![License: MIT](https://img.shields.io/badge/License-MIT-38bdf8.svg)](LICENSE)

**SentinelGate** is a lightweight, high-throughput **Resilient API Gateway, Rate Limiter, Circuit Breaker & Real-Time Traffic Control Plane** built with **Java 21 Virtual Threads** and **Spring Boot 3.5**.

It implements core distributed-systems resilience primitives from scratch—without heavy external runtime dependencies—and pairs them with an embedded dark-mode control plane streamed over **Server-Sent Events (SSE)** for live fault injection, virtual-thread burst testing, and policy tuning.

---

## Key Capabilities

- **Lock-Free Rate Limiting (`TokenBucketRateLimiter` & `SlidingWindowRateLimiter`)** — Per-key CAS (`AtomicReference`) state machines backed by monotonic nanosecond clocks, returning RFC-compliant `Retry-After`, `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-RateLimit-Algorithm` headers.
- **Thread-Safe Circuit Breaker FSM (`CircuitBreaker`)** — `CLOSED → OPEN → HALF_OPEN → CLOSED` state machine with a circular outcome ring buffer, bounded half-open recovery probes, live threshold reconfiguration, and non-blocking transition event emission.
- **Dependency-Free HMAC-SHA256 JWT Auth (`JwtTokenService`)** — Pure `javax.crypto.Mac` HS256 JWT issuance and constant-time (`MessageDigest.isEqual`) verification with expiration enforcement.
- **Java 21 Virtual Threads** — Enabled globally (`spring.threads.virtual.enabled=true`) and powering the built-in concurrent burst generator (`Executors.newVirtualThreadPerTaskExecutor()`).
- **Chaos Fault Injection & Live SSE Control Plane** — Inject failure percentages, artificial latency, and jitter per service, fire concurrent virtual-thread traffic bursts, mint demo JWTs, and watch throughput, P50/P95/P99 latency, and circuit transitions stream live in `/`.
- **Dual Upstream Adapter** — Supports deterministic/chaos-injectable simulated services (`sim://...`) out of the box as well as live HTTP/HTTPS forwarding via `java.net.http.HttpClient`.
- **Interactive OpenAPI / Swagger UI** — Auto-generated documentation at `/swagger-ui.html` and `/api/openapi.json`.

---

## Architecture

### Request Execution Pipeline

```mermaid
flowchart LR
    Client["Client / Control Plane"] --> GC["GatewayController\n/gateway/{serviceId}/**"]
    GC --> RR["1. Route Resolution\nRouteRegistry"]
    RR -->|404 Unknown| E404["404 ROUTE_NOT_FOUND"]
    RR --> JWT["2. HS256 JWT Guard\nJwtTokenService"]
    JWT -->|401 Invalid/Missing| E401["401 UNAUTHORIZED"]
    JWT --> RL["3. Rate Limiter\nToken Bucket / Sliding Window"]
    RL -->|429 Exhausted| E429["429 RATE_LIMIT_EXCEEDED\n+ Retry-After"]
    RL --> CB["4. Circuit Breaker FSM\nCLOSED / OPEN / HALF_OPEN"]
    CB -->|503 Fast-Fail| E503["503 CIRCUIT_BREAKER_OPEN\n+ Retry-After"]
    CB --> UA["5. UpstreamAdapter\nVirtual Threads + Chaos"]
    UA -->|200 OK| OK["200 Response + Gateway Headers"]
    UA -->|5xx / Timeout| E502["502 UPSTREAM_FAILURE\n(records CB failure)"]

    OK -.-> MET["MetricsCollector (LongAdder + P50/P95/P99)"]
    E401 -.-> MET
    E429 -.-> MET
    E503 -.-> MET
    E502 -.-> MET
    MET -.-> SSE["GatewayEventBus\nSSE /api/events/stream"]
```

### Circuit Breaker Finite State Machine

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN : bufferedCalls >= minimumNumberOfCalls\nAND failureRate >= failureRateThreshold
    OPEN --> HALF_OPEN : openDurationMs cooldown elapsed\n(allow permittedHalfOpenCalls probes)
    HALF_OPEN --> CLOSED : All permittedHalfOpenCalls probes succeed
    HALF_OPEN --> OPEN : Any recovery probe fails
    OPEN --> CLOSED : Manual control-plane reset
    HALF_OPEN --> CLOSED : Manual control-plane reset
```

---

## Pre-Configured Demo Routes

| Service ID | Display Name | Auth | Rate Limiter | Default Policy |
| :--- | :--- | :--- | :--- | :--- |
| `auth-service` | Auth & Identity Service | Public | `TOKEN_BUCKET` | 25 rps · burst 30 |
| `payments-api` | Payments Settlement API | **JWT Required** | `TOKEN_BUCKET` | 15 rps · burst 20 |
| `telemetry-ingest` | Telemetry Ingest Pipeline | Public | `SLIDING_WINDOW` | 35 rps · burst 35 |
| `inventory-core` | Inventory Reservation Core | Public | `TOKEN_BUCKET` | 20 rps · burst 25 |

---

## API Reference

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/` | Embedded dark-mode real-time Control Plane UI |
| `GET` | `/swagger-ui.html` | Interactive Swagger / OpenAPI 3 documentation |
| `GET/POST/PUT/DELETE` | `/gateway/{serviceId}/**` | Resilient reverse-proxy entry point (`X-Client-Id`, `Authorization`) |
| `GET` | `/api/health` | Runtime health, JDK version, virtual threads, uptime, SSE subscribers |
| `GET` | `/api/routes` | List all routes with live policies, chaos profiles, circuits & metrics |
| `PUT` | `/api/routes/{serviceId}` | Live-update rate limiter algorithm, RPS/burst, auth, or CB thresholds |
| `POST` | `/api/routes/{serviceId}/reset-circuit` | Force-reset a service circuit breaker back to `CLOSED` |
| `GET` | `/api/metrics` | Global & per-service counts, rolling 10s RPS, and P50/P95/P99 latency |
| `GET` | `/api/events/stream` | Real-time Server-Sent Events (`connected`, `metrics`, `gateway-event`, `circuit-transition`) |
| `GET` | `/api/events/recent` | Fetch recent buffered gateway and control-plane events |
| `GET` | `/api/circuits/transitions` | Fetch recent circuit-breaker FSM state transitions |
| `POST` | `/api/chaos/{serviceId}` | Inject chaos (`failurePercent`, `artificialLatencyMs`, `jitterMs`) |
| `POST` | `/api/traffic/burst/{serviceId}` | Fire 1–200 concurrent requests on Java 21 Virtual Threads |
| `POST` | `/api/auth/token` | Mint an HMAC-SHA256 (HS256) signed JWT for protected routes |

---

## Quick Start

### Run Locally with Maven Wrapper (Java 21+)

```bash
./mvnw spring-boot:run
```

On Windows PowerShell:

```powershell
.\mvnw.cmd spring-boot:run
```

Open the live control plane at **http://localhost:8080** or OpenAPI docs at **http://localhost:8080/swagger-ui.html**.

### Run with Docker

```bash
docker build -t sentinelgate:1.0.0 .
docker run --rm -p 8080:8080 sentinelgate:1.0.0
```

### Example `curl` Walkthrough

```bash
# 1. Proxy a public route
curl -i -H "X-Client-Id: demo-user" http://localhost:8080/gateway/auth-service/v1/session

# 2. Mint an HS256 JWT and call the JWT-protected payments-api
TOKEN=$(curl -s -X POST http://localhost:8080/api/auth/token \
  -H "Content-Type: application/json" \
  -d '{"subject":"ops-admin","roles":["PAYMENTS"],"ttlSeconds":3600}' | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')

curl -i -H "Authorization: Bearer $TOKEN" http://localhost:8080/gateway/payments-api/v1/charge

# 3. Inject 100% outage chaos and fire a 40-request Java 21 virtual-thread burst
curl -s -X POST http://localhost:8080/api/chaos/inventory-core \
  -H "Content-Type: application/json" \
  -d '{"failurePercent":100,"artificialLatencyMs":15,"jitterMs":5}'

curl -s -X POST http://localhost:8080/api/traffic/burst/inventory-core \
  -H "Content-Type: application/json" \
  -d '{"count":40,"clientId":"chaos-demo"}'
```

---

## Testing & Verification

Run the full build, unit tests, Spring Boot integration tests, and executable JAR packaging:

```bash
./mvnw -B verify
```

| Test Suite | Tests | Scope |
| :--- | :---: | :--- |
| `TokenBucketRateLimiterTest` | 5 | Burst capacity, continuous refill, key isolation, input validation, virtual-thread concurrency |
| `SlidingWindowRateLimiterTest` | 4 | Window limits, weighted previous-window boundary smoothing, reset/validation, concurrency |
| `CircuitBreakerTest` | 4 | Full `CLOSED → OPEN → HALF_OPEN → CLOSED` lifecycle, probe failure reopen, ring eviction, validation |
| `JwtTokenServiceTest` | 4 | HS256 signing & Bearer verification, tamper & wrong-secret rejection, expiry, input validation |
| `GatewayIntegrationTest` | 7 | Full `@SpringBootTest` + `MockMvc` end-to-end `200`, `401`, `429 + Retry-After`, `503` circuit-open, chaos, virtual-thread burst, metrics, and dashboard |
| **Total** | **24** | **0 failures · 0 errors · 0 skipped** |

---

## License

Licensed under the [MIT License](LICENSE) — Copyright © 2026 **Kıvanç Mete Taşkıran**.
