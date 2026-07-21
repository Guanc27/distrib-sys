# distrib-sys

Portfolio projects in distributed systems: Raft consensus for a replicated KV store, and a containerized document-embedding pipeline with gRPC workers and vector search.

## Projects

| Directory | Description |
|-----------|-------------|
| [`raft-kv/`](raft-kv/) | 3-node Raft-backed key-value store with partition/heal failure injection |
| [`embedding-pipeline/`](embedding-pipeline/) | gRPC task broker, scalable embedding workers, Qdrant cosine kNN over Wikipedia chunks |

## Resume highlights

- Implemented Raft consensus in Go (randomized election, log replication with conflict backoff, majority commit, leader redirect) for a 3-node replicated KV store with Docker partition/heal failure injection.
- Built a containerized document-embedding pipeline: gRPC task broker with at-least-once delivery, scalable workers driving a sentence-transformers subprocess, and Qdrant cosine kNN search over chunked Wikipedia corpus.
- Designed end-to-end ops surfaces — kvctl put/get/primary CLI against Raft leaders, and producer/query CLIs for indexing + semantic retrieval — with Compose scaling for multi-worker embedding.

## Quick start

```bash
# Raft KV
cd raft-kv && go test ./... && go build ./...

# Embedding pipeline
cd embedding-pipeline && go build ./...
```

See each project's README for Docker Compose, CLIs, and run instructions.
