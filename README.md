# School Management Platform

A BigData showcase application built with Scala, demonstrating event-driven architecture with real-time streaming and analytics.

## Architecture

```
┌─────────────┐     ┌───────────┐     ┌────────────┐     ┌────────────┐
│   Frontend  │────▶│  GraphQL  │────▶│  H2 (SQL)  │     │ ClickHouse │
│  Dashboard  │◀────│   API     │     │  Schools   │     │   Visits   │
└─────────────┘     └───────────┘     │  Mentors   │     │ (time-series)│
                         │            │  Pupils    │     └────────────┘
                         │            │  Aggregates│           ▲
                    WebSocket         └────────────┘           │
                   Subscriptions           ▲                   │
                         │                 │              ┌────────────┐
                         ▼                 │              │   Kafka    │
                    ┌──────────┐     ┌─────────────┐     │  Consumer  │
                    │  ZIO Hub │◀────│  Lifecycle  │◀────│            │
                    └──────────┘     │  Consumer   │     └────────────┘
                                     └─────────────┘           ▲
                                                               │
┌─────────────┐     ┌───────────────┐     ┌────────────┐      │
│   Spark     │────▶│ lifecycle_stats│     │   Kafka    │──────┘
│  Streaming  │     │ visit_stats   │     │  (Docker)  │
└─────────────┘     └───────────────┘     └────────────┘
       ▲                                        ▲
       │                                        │
       └────────────────────────────────────────┘
                    reads from Kafka
```

## Tech Stack

- **Scala 2.13** + **ZIO 2** — effect system, DI via ZLayer
- **Caliban** — GraphQL server with subscriptions (WebSocket)
- **Doobie** — JDBC for H2 (PostgreSQL mode)
- **ClickHouse** — columnar DB for high-volume visit events (via Testcontainers)
- **Apache Kafka** — event streaming (via Testcontainers)
- **Apache Spark** — structured streaming for windowed aggregations
- **ZIO Query (DataLoader)** — batched data fetching to solve N+1

## The N+1 Problem & DataLoader Pattern

### Problem

When querying pupils with their school and mentor:

```graphql
{
  pupils {
    data {
      fullName
      school { name }
      mentor { fullName }
    }
  }
}
```

**Without DataLoader** (N+1 queries):
```
1 query:  SELECT * FROM pupils LIMIT 10
10 queries: SELECT * FROM schools WHERE id = ?  (one per pupil)
10 queries: SELECT * FROM mentors WHERE id = ?  (one per pupil)
= 21 total queries
```

This scales linearly — 100 pupils = 201 queries.

### Solution: ZQuery DataLoader

We use ZIO's `ZQuery` with `DataSource.Batched` to automatically batch and deduplicate requests:

```scala
// DataSource batches all school requests into one query
private def schoolDataSource(schoolRepo: SchoolRepo) =
  new DataSource.Batched[Any, GetSchool] {
    def run(requests: Chunk[GetSchool]) = {
      val ids = requests.map(_.id).toList
      schoolRepo.findByIds(ids).map { schools =>
        // Map results back to individual requests
        val byId = schools.map(s => s.id -> s).toMap
        requests.foldLeft(CompletedRequestMap.empty) { (map, req) =>
          map.insert(req, Exit.succeed(byId(req.id)))
        }
      }
    }
  }

// In PupilView, use ZQuery instead of Task
case class PupilView(
  school: ZQuery[Any, CalibanError, School],  // batched!
  mentor: ZQuery[Any, CalibanError, Mentor],  // batched!
)
```

**With DataLoader** (3 queries total):
```
1 query:  SELECT * FROM pupils LIMIT 10
1 query:  SELECT * FROM schools WHERE id IN (1, 2, 3)  (batched!)
1 query:  SELECT * FROM mentors WHERE id IN (1, 2)     (batched + deduped!)
= 3 total queries
```

### Key Benefits

1. **Automatic batching** — multiple `findById` calls in the same GraphQL resolution step are combined into one `findByIds`
2. **Deduplication** — if 5 pupils share the same school, only 1 request is made
3. **Transparent** — resolvers don't need to know about batching, they just return `ZQuery`
4. **Composable** — works with Caliban's schema derivation out of the box

## Query Security

The API is protected against abusive queries with three layers of defense:

| Guard | Limit | Rejects |
|-------|-------|---------|
| Max Depth | 10 | Deeply nested queries |
| Max Fields | 50 | Overly broad queries |
| Cost Estimation | 500 | Expensive field combinations |

### Cost Model

| Field | Cost |
|-------|------|
| Scalar fields (`name`, `email`, etc.) | 1 |
| Relations (`school`, `mentor`) | 5 |
| Visits (ClickHouse query) | 10 |
| Pupils list | 20 |

Example rejection:
```json
{"errors": [{"message": "Query is too deep: 11 > 10"}]}
{"errors": [{"message": "Query has too many fields: 51 > 50"}]}
{"errors": [{"message": "Query costs too much: 520.0 > 500.0"}]}
```

## Running

Prerequisites: Docker running (for Kafka + ClickHouse containers)

### Main application

```bash
sbt run
```

On startup the app will:
1. Start Kafka container (Testcontainers)
2. Start ClickHouse container (Testcontainers)
3. Start H2 in-memory DB with TCP server on port 9093
4. Start dummy event producers
5. Start Kafka consumers
6. Start HTTP server on port 8080

Look for this line in logs:
```
Kafka bootstrap: localhost:XXXXX (use for spark-submit)
```

### Spark aggregator (separate process)

In a second terminal, using the Kafka bootstrap from the logs above:

```bash
./run-spark.sh localhost:XXXXX
```

Or manually:
```bash
sbt "runMain spark.VisitAggregator localhost:XXXXX jdbc:h2:tcp://localhost:9093/mem:app;MODE=PostgreSQL"
```

For production (cluster mode):
```bash
spark-submit \
  --class spark.VisitAggregator \
  --master yarn \
  --deploy-mode cluster \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.4 \
  target/scala-2.13/something_2.13-0.1.0-SNAPSHOT.jar \
  kafka-broker:9092 \
  jdbc:postgresql://db-host:5432/app
```

### Access

- http://localhost:8080/dashboard — real-time dashboard (login: admin / admin123)
- http://localhost:8080/graphiql — GraphQL playground
- http://localhost:8080/schema — SDL schema
- http://localhost:8080/health — component health check

## Features

- **GraphQL API** with queries, mutations, subscriptions
- **Apollo Persisted Queries** — hash-based query caching for bandwidth savings and security
- **Real-time dashboard** with WebSocket-powered live events
- **Explore tab** with searchable tree (School → Mentor → Pupil)
- **Healthcheck tab** with component status and throughput metrics
- **Lifecycle tracking** with windowed aggregation (Spark)
- **Visit events** stored in ClickHouse for high-volume time-series
- **Dummy producers** generating realistic event streams
- **Graceful shutdown** with container cleanup on crash

## Apollo Persisted Queries

The server supports the [Apollo Persisted Queries](https://www.apollographql.com/docs/apollo-server/performance/apq/) protocol, which reduces bandwidth by allowing clients to send a SHA-256 hash instead of the full query text.

### How it works

```
┌────────┐                          ┌────────┐
│ Client │                          │ Server │
└───┬────┘                          └───┬────┘
    │  POST {hash: "abc123"}            │
    │──────────────────────────────────▶│
    │  {error: "PersistedQueryNotFound"} │
    │◀──────────────────────────────────│
    │                                   │
    │  POST {query: "...", hash: "abc123"}
    │──────────────────────────────────▶│  ← caches query
    │  {data: {...}}                    │
    │◀──────────────────────────────────│
    │                                   │
    │  POST {hash: "abc123"}            │  ← subsequent requests
    │──────────────────────────────────▶│  ← uses cache, no parsing
    │  {data: {...}}                    │
    │◀──────────────────────────────────│
```

### Benefits

1. **Reduced bandwidth** — send 64-byte hash instead of multi-KB query
2. **Security** — can whitelist known hashes in production
3. **Faster execution** — cached queries skip parsing and validation
4. **CDN-friendly** — hash-based GET requests can be edge-cached

### Testing with curl

```bash
# Generate hash
HASH=$(echo -n '{ schools { id name } }' | shasum -a 256 | cut -d' ' -f1)

# Step 1: Hash only → PersistedQueryNotFound
curl -X POST http://localhost:8080/graphql \
  -H 'Content-Type: application/json' \
  -d "{\"extensions\":{\"persistedQuery\":{\"version\":1,\"sha256Hash\":\"$HASH\"}}}"

# Step 2: Hash + query → executes and caches
curl -X POST http://localhost:8080/graphql \
  -H 'Content-Type: application/json' \
  -d "{\"query\":\"{ schools { id name } }\",\"extensions\":{\"persistedQuery\":{\"version\":1,\"sha256Hash\":\"$HASH\"}}}"

# Step 3: Hash only → executes from cache!
curl -X POST http://localhost:8080/graphql \
  -H 'Content-Type: application/json' \
  -d "{\"extensions\":{\"persistedQuery\":{\"version\":1,\"sha256Hash\":\"$HASH\"}}}"
```

### In GraphiQL

GraphiQL doesn't natively support APQ, but you can test via the Network tab:
1. Run any query in GraphiQL
2. Copy the query text
3. Generate SHA-256: `echo -n '<query>' | shasum -a 256`
4. Use the hash in subsequent requests via curl or the requests.http file

## Authentication & Authorization

The API uses JWT-based authentication with Bearer tokens.

### Login

```bash
curl -X POST http://localhost:8080/login \
  -H 'Content-Type: application/json' \
  -d '{"username": "admin", "password": "admin123"}'
# Returns: {"token": "eyJ..."}
```

### Using the token

```bash
# GraphQL with auth
curl -X POST http://localhost:8080/graphql \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer <token>' \
  -d '{"query": "{ schools { id name } }"}'

# WebSocket subscriptions: pass token as query param
ws://localhost:8080/ws?token=<token>
```

### Users (demo)

| Username | Password | Role | Access |
|----------|----------|------|--------|
| admin | admin123 | admin | All queries and mutations |
| viewer | viewer123 | viewer | Read-only queries |

### Dashboard

The dashboard at `/dashboard` includes a login form. After login, the JWT is stored in localStorage and sent with all API requests.

### Public endpoints (no auth required)

- `POST /login`
- `GET /health`
- `GET /dashboard`
- `GET /graphiql`

### Production considerations

This is a **simplified demo** implementation. For production:

| Aspect | Current (demo) | Production |
|--------|---------------|------------|
| User store | Hardcoded map | Database / LDAP / OAuth2 provider |
| Secret key | Hardcoded string | Environment variable / Vault |
| Token expiry | 24 hours | Configurable, with refresh tokens |
| Password storage | Plain text comparison | bcrypt/argon2 hashed |
| Role model | admin/viewer | RBAC with fine-grained permissions |
| Token revocation | Not supported | Redis blacklist / short-lived + refresh |
| Rate limiting | None | Per-user rate limits |
| HTTPS | Not enforced | Required in production |

## Distributed Deployment

Currently the app runs as a **single JVM monolith**. To deploy as a distributed system:

### What needs to change

| Component | Current (single JVM) | Distributed |
|-----------|---------------------|-------------|
| Spark | `local[4]` in-process | Spark cluster (YARN/Kubernetes) with separate driver + executors |
| H2 (SQL) | In-memory, single JVM | PostgreSQL / CockroachDB (shared, network-accessible) |
| Kafka consumer | Single consumer instance | Consumer group with N instances (Kafka auto-partitions) |
| ClickHouse | Single JDBC connection | Connection pool (HikariCP) + ClickHouse cluster (sharded/replicated) |
| WebSocket events | ZIO Hub (in-memory) | Redis Pub/Sub or dedicated Kafka topic for cross-node fan-out |
| Persisted query cache | In-memory ConcurrentHashMap | Redis or Hazelcast (shared cache) |
| GraphQL server | Single instance | Multiple instances behind load balancer (stateless) |
| Session/Auth | JWT (stateless) | Already distributed ✔ (no changes needed) |
| Config | File-based | Consul / etcd / environment variables |
| Health checks | Local only | Kubernetes liveness/readiness probes |

### Deployment architecture

```
┌─────────────┐
│ Load Balancer│
└─────┬───────┘
      │
┌─────┼───────────────┐
│     │                 │
┌───┴───┐  ┌────────┐  ┌─┴──────┐
│ API #1 │  │ API #2  │  │ API #N  │  (GraphQL + REST, stateless)
└────┬───┘  └────┬───┘  └───┬────┘
     │           │           │
     └───────────┼───────────┘
                 │
    ┌───────────┼─────────────┐
    │            │              │
┌───┴────┐ ┌────┴─────┐ ┌─────┴──────┐
│PostgreSQL│ │ Kafka     │ │ ClickHouse  │
│ (shared) │ │ (cluster) │ │ (cluster)   │
└─────────┘ └──────────┘ └────────────┘
                 │
          ┌──────┴───────┐
          │ Spark Cluster │
          │ (YARN / K8s)  │
          └──────────────┘
```

### Key changes required

1. **Replace H2 with PostgreSQL** — change JDBC URL and add connection pooling (HikariCP already in deps)
2. **Externalize Kafka** — remove Testcontainers, point to Kafka cluster brokers
3. **Externalize ClickHouse** — remove Testcontainers, point to ClickHouse cluster
4. **Submit Spark job separately** — extract `VisitAggregator` into a standalone Spark application, submit to cluster via `spark-submit`
5. **Add Redis** — for WebSocket event fan-out across API instances and persisted query cache
6. **Containerize** — Docker image for the API server, Helm chart for Kubernetes
7. **Observability** — add OpenTelemetry tracing, Prometheus metrics, structured logging
