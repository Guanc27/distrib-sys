# embedding-pipeline

Containerized document-embedding pipeline: a gRPC task broker with at-least-once delivery, scalable workers that drive a sentence-transformers subprocess, and Qdrant cosine kNN search over a chunked Wikipedia corpus.

## Components

| Component | Role |
|-----------|------|
| **Broker** | Accepts tasks, queues them, tracks completion, re-enqueues stalled work via heartbeats |
| **Worker** | Polls broker, embeds chunks, upserts vectors to Qdrant, completes tasks |
| **Producer** | Reads corpus, chunks articles, submits tasks, waits for completion |
| **Query** | Embeds a query and runs top-K semantic search in Qdrant |

## Prerequisites

- Go 1.24+
- Python 3.11+ with `pip install -r tools/embedder/requirements.txt` (for real embeddings)
- Qdrant (`docker run -d -p 6333:6333 -p 6334:6334 qdrant/qdrant:latest`) for local runs

## Local development

```bash
go build ./...

# Terminal 1 — broker
go run ./broker --port=9000

# Terminal 2 — worker (mock embedder, no Python)
go build -o /tmp/mock_embedder ./tools/mock_embedder
go run ./worker \
  --broker=localhost:9000 \
  --qdrant=localhost:6334 \
  --embedder=/tmp/mock_embedder

# Terminal 3 — producer
go run ./producer \
  --corpus=corpus/wiki.jsonl.gz \
  --broker=localhost:9000

# Terminal 4 — query
go run ./query "Byzantine fault tolerance" \
  --qdrant=localhost:6334 \
  --embedder="python3 tools/embedder/embedder.py" \
  --top=5
```

## Docker Compose

```bash
docker compose up --build --scale worker=1 -d

go run ./producer --corpus=corpus/wiki.jsonl.gz --broker=localhost:9000

go run ./query "Byzantine fault tolerance" \
  --qdrant=localhost:6334 \
  --embedder="python3 tools/embedder/embedder.py" \
  --top=5

# Scale workers
docker compose up --scale worker=4 -d
```

## Layout

```
embedding-pipeline/
├── broker/           # gRPC task broker
├── worker/           # embed + upsert workers
├── producer/         # corpus indexer CLI
├── query/            # semantic search CLI
├── proto/            # broker protobuf
├── tools/embedder/   # sentence-transformers subprocess
├── tools/mock_embedder/
├── corpus/           # Wikipedia JSONL (gzipped)
├── Dockerfile.broker
├── Dockerfile.worker
└── docker-compose.yml
```
