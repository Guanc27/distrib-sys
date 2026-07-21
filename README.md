# distrib-sys

Portfolio projects in distributed systems: Raft consensus for a replicated KV store, and a containerized document-embedding pipeline with gRPC workers and vector search.

## Projects

| Directory | Description |
|-----------|-------------|
| [`raft-kv/`](raft-kv/) | 3-node Raft-backed key-value store with partition/heal failure injection |
| [`embedding-pipeline/`](embedding-pipeline/) | gRPC task broker, scalable embedding workers, Qdrant cosine kNN over Wikipedia chunks |

## Quick start

```bash
# Raft KV
cd raft-kv && go test ./... && go build ./...

# Embedding pipeline
cd embedding-pipeline && go build ./...
```

See each project's README for Docker Compose, CLIs, and run instructions.
