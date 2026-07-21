# raft-kv

Raft-backed replicated key-value store in Go. A 3-node cluster elects a leader, replicates a log with majority commit, and serves Put/Get over gRPC. Followers redirect writes to the current leader.

## Features

- Randomized election timeouts and RequestVote-based leader election
- AppendEntries log replication with conflict-index backoff
- Majority commit and apply loop into an in-memory KV store
- Leader redirect via `redirect_addr` on Put; GetPrimary for discovery
- Docker Compose cluster with network partition / heal injection

## Quick start

```bash
go test ./... -race
go build ./...
```

### Docker (recommended)

```bash
make docker-up          # build and start 3 nodes
make docker-logs
go run ./client primary localhost:17000
go run ./client put foo bar localhost:17000
go run ./client get foo localhost:17001
make docker-partition NODE=node0
make docker-heal NODE=node0
make docker-down
```

### Local processes

```bash
go run ./server --id=0 --config=nodeconfig.json
go run ./server --id=1 --config=nodeconfig.json
go run ./server --id=2 --config=nodeconfig.json
```

## Layout

| Path | Role |
|------|------|
| `raft/` | Raft state machine (election, replication, commit) |
| `server/` | KVStore gRPC service wired to Raft |
| `client/` | `kvctl` CLI — put / get / primary |
| `internal/log/` | Append-only Raft log |
| `internal/store/` | Thread-safe in-memory KV map |
| `config/` | Cluster topology loader |
| `proto/` | kvstore + raft protobuf definitions |

## Ports

| Node | Client | Peer |
|------|--------|------|
| 0 | 17000 | 17100 |
| 1 | 17001 | 17101 |
| 2 | 17002 | 17102 |

## Makefile

```bash
make build
make test-raft
make test-election       # -run TestElection
make test-replication    # -run TestReplication
make test-safety         # -run TestSafety
make docker-up / docker-down / docker-partition / docker-heal
```
