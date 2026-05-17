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

## Running

Prerequisites: Docker running (for Kafka + ClickHouse containers)

```bash
sbt run
```

Then open:
- http://localhost:8080/dashboard — real-time dashboard
- http://localhost:8080/graphiql — GraphQL playground
- http://localhost:8080/schema — SDL schema

## Features

- **GraphQL API** with queries, mutations, subscriptions
- **Real-time dashboard** with WebSocket-powered live events
- **Explore tab** with searchable tree (School → Mentor → Pupil)
- **Healthcheck tab** with component status and throughput metrics
- **Lifecycle tracking** with windowed aggregation (Spark)
- **Visit events** stored in ClickHouse for high-volume time-series
- **Dummy producers** generating realistic event streams
- **Graceful shutdown** with container cleanup on crash
