# qdrant-lite

Task scheduler with DAG execution in Go. No external dependencies for core logic.

Tasks are modeled as a directed acyclic graph. The scheduler resolves dependencies via topological sort, executes ready tasks in a bounded worker pool, and checkpoints progress for crash recovery. Failed tasks skip their dependent subgraph while independent paths continue.

## Run

```bash
go run main.go
```

## Test

```bash
go test ./... -race              # unit + integration
go test ./... -race -bench=.     # benchmarks
```

## Structure

```text
pkg/dag/          Directed acyclic graph (DFS cycle detection, Kahn's topological sort)
pkg/executor/     Bounded worker pool (backpressure via channel, context cancellation)
pkg/checkpoint/   Persistence interface (in-memory, PostgreSQL)
pkg/scheduler/    Orchestration (task state machine, partial failure, checkpoint recovery)
```

## References

- Cormen, Leiserson, Rivest, Stein — Introduction to Algorithms (DFS, topological sort)
- Kahn (1962) — Topological sorting of large networks
