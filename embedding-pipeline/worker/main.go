// Worker — embedding pipeline worker.
//

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/big"
	"os"
	"os/exec"
	"strings"
	"time"

	pb "github.com/Guanc27/distrib-sys/embedding-pipeline/proto"

	qdrant "github.com/qdrant/go-client/qdrant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// ──────────────────────────────────────────────────────────────────────────────
// Tunable constants
// ──────────────────────────────────────────────────────────────────────────────

const (
	PollInterval      = 100 * time.Millisecond
	HeartbeatInterval = 3 * time.Second
	VectorDim         = 384
	QdrantCollection  = "documents"
)

// ──────────────────────────────────────────────────────────────────────────────
// Subprocess protocol types
// ──────────────────────────────────────────────────────────────────────────────

type embedRequest struct {
	ChunkID string `json:"chunk_id"`
	Text    string `json:"text"`
}

type embedResponse struct {
	ChunkID string    `json:"chunk_id"`
	Vector  []float32 `json:"vector"`
}

// taskPayload mirrors what the producer encodes in Task.Payload.
type taskPayload struct {
	DocID   string `json:"doc_id"`
	ChunkID string `json:"chunk_id"`
	Title   string `json:"title"`
	Text    string `json:"text"`
}

// ──────────────────────────────────────────────────────────────────────────────
// Subprocess management
// ──────────────────────────────────────────────────────────────────────────────

type embedder struct {
	cmd    *exec.Cmd
	stdin  *bufio.Writer
	stdout *bufio.Scanner
}

// startEmbedder spawns the embedding subprocess described by cmdStr.
// cmdStr may be a space-separated command + arguments (e.g. "python3 embedder.py").
func startEmbedder(cmdStr string) (*embedder, error) {
	// start the process, and return an *embedder.

	string_parts := strings.Fields(cmdStr)

	if len(string_parts) == 0 {
		return nil, fmt.Errorf("empty command string")
	}

	cmd := exec.Command(string_parts[0], string_parts[1:]...)

	// set up pipes for stdin and stdout
	Inpipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to get stdin pipe %w", err)
	}

	Outpipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to get stdout pipe %w", err)
	}

	errr := cmd.Start()
	if errr != nil {
		return nil, fmt.Errorf("failed to start command %w", err)
	}

	// return embedder
	return &embedder{
		cmd:    cmd,
		stdin:  bufio.NewWriter(Inpipe),
		stdout: bufio.NewScanner(Outpipe),
	}, nil

}

// embed sends one request line and reads one response line.
func (e *embedder) embed(req embedRequest) (embedResponse, error) {
	// line from e.stdout, unmarshal into embedResponse and return.
	// one json line per request
	data, err := json.Marshal(req)
	if err != nil {
		return embedResponse{}, fmt.Errorf("failed to marshal request %w", err)
	}

	// write one JSON line to stdin, terminated by newline.
	// The embedder reads line-delimited JSON, so the newline is required.
	if _, err := fmt.Fprintf(e.stdin, "%s\n", data); err != nil {
		return embedResponse{}, fmt.Errorf("failed to write to stdin: %w", err)
	}

	// flush to ensure the subprocess receives the data
	if err := e.stdin.Flush(); err != nil {
		return embedResponse{}, fmt.Errorf("failed to flush stdin %w", err)
	}

	// read one line from stdout
	if !e.stdout.Scan() {
		if err := e.stdout.Err(); err != nil {
			return embedResponse{}, fmt.Errorf("read embedder stdout %w", err)
		}
	}

	// unmarshal response, one line per response
	var resp embedResponse
	if err := json.Unmarshal(e.stdout.Bytes(), &resp); err != nil {
		return embedResponse{}, fmt.Errorf("failed to unmarshal response %w", err)
	}
	return resp, nil
}

// ──────────────────────────────────────────────────────────────────────────────
// Qdrant helpers
// ──────────────────────────────────────────────────────────────────────────────

// chunkIDToUUID deterministically converts a string chunk ID to a Qdrant point
// ID by treating the FNV-64 hash as the low 64 bits of a UUID.
func chunkIDToUUID(chunkID string) *qdrant.PointId {
	// Simple deterministic mapping: hash the chunk ID.
	h := fnv64(chunkID)
	return &qdrant.PointId{
		PointIdOptions: &qdrant.PointId_Num{Num: h},
	}
}

func fnv64(s string) uint64 {
	const prime = 1099511628211
	h := big.NewInt(0)
	offset := new(big.Int).SetUint64(14695981039346656037)
	p := new(big.Int).SetUint64(prime)
	mod := new(big.Int).Lsh(big.NewInt(1), 64)
	h.Set(offset)
	for i := 0; i < len(s); i++ {
		h.Xor(h, big.NewInt(int64(s[i])))
		h.Mul(h, p)
		h.Mod(h, mod)
	}
	return h.Uint64()
}

// upsertVector writes one embedding point to the Qdrant collection.
func upsertVector(ctx context.Context, client qdrant.PointsClient, p taskPayload, vector []float32) error {
	//
	// Point ID: chunkIDToUUID(p.ChunkID)
	// Vector:   qdrant.NewVectors(vector...)   — single unnamed vector
	// Payload:  qdrant.NewValueMap(map[string]any{"doc_id":..., "title":..., "text":...})
	//
	// create single qdrant point and upsert to collection QdrantCollection

	point := &qdrant.PointStruct{
		Id:      chunkIDToUUID(p.ChunkID),
		Vectors: qdrant.NewVectors(vector...),
		Payload: qdrant.NewValueMap(map[string]any{
			"doc_id": p.DocID,
			"title":  p.Title,
			"text":   p.Text,
		}),
	}

	req := &qdrant.UpsertPoints{
		CollectionName: QdrantCollection,
		Points:         []*qdrant.PointStruct{point},
	}

	if _, err := client.Upsert(ctx, req); err != nil {
		return fmt.Errorf("failed to upsert point: %w", err)
	}

	return nil
}

// creates the Qdrant collection if needed (create only). Retries while Qdrant is still starting.
func ensureCollection(ctx context.Context, client qdrant.CollectionsClient) error {
	const maxAttempts = 30
	createReq := &qdrant.CreateCollection{
		CollectionName: QdrantCollection,
		VectorsConfig: qdrant.NewVectorsConfig(&qdrant.VectorParams{
			Size:     VectorDim,
			Distance: qdrant.Distance_Cosine,
		}),
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		_, err := client.Create(ctx, createReq)
		if err == nil {
			return nil
		}
		if collectionAlreadyExists(err) {
			return nil
		}
		if attempt < maxAttempts && isQdrantRetryable(err) {
			time.Sleep(time.Second)
			continue
		}
		return fmt.Errorf("create collection: %w", err)
	}
	return fmt.Errorf("create collection: qdrant not ready after %d attempts", maxAttempts)
}

// checks if collection already exists, if so returns true
func collectionAlreadyExists(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exist") || strings.Contains(msg, "already_exists")
}

// checks if qdrant is retryable, if so returns true
func isQdrantRetryable(err error) bool {
	if st, ok := status.FromError(err); ok {
		return st.Code() == codes.Unavailable
	}
	return strings.Contains(err.Error(), "connection refused")
}

// ──────────────────────────────────────────────────────────────────────────────
// Main worker loop
// ──────────────────────────────────────────────────────────────────────────────

func run(brokerAddr, qdrantAddr, embedderCmd string) error {
	// ── Connect to broker ────────────────────────────────────────────────────
	brokerConn, err := grpc.NewClient(brokerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial broker: %w", err)
	}
	defer brokerConn.Close()
	brokerClient := pb.NewBrokerClient(brokerConn)

	// ── Connect to Qdrant ────────────────────────────────────────────────────
	// qdrant.PointsClient. Qdrant's gRPC port is 6334 (HTTP/REST is 6333).
	// The worker flag --qdrant accepts host:grpc_port (e.g. localhost:6334).
	qdrantConn, err := grpc.NewClient(qdrantAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))

	if err != nil {
		return fmt.Errorf("couldn't dial qdrant %w", err)
	}
	defer qdrantConn.Close()

	// assign qdrant client
	qdrantClient := qdrant.NewPointsClient(qdrantConn)
	collectionsClient := qdrant.NewCollectionsClient(qdrantConn)
	if err := ensureCollection(context.Background(), collectionsClient); err != nil {
		return fmt.Errorf("ensure qdrant collection: %w", err)
	}

	// ── Spawn embedding subprocess ───────────────────────────────────────────
	emb, err := startEmbedder(embedderCmd)
	if err != nil {
		return fmt.Errorf("start embedder: %w", err)
	}

	// ── Worker ID ────────────────────────────────────────────────────────────
	workerID := fmt.Sprintf("worker-%d", os.Getpid())
	log.Printf("worker %s starting (broker=%s qdrant=%s)", workerID, brokerAddr, qdrantAddr)

	// ── Poll loop ────────────────────────────────────────────────────────────
	for {
		ctx := context.Background()

		resp, err := brokerClient.Poll(ctx, &pb.PollRequest{WorkerId: workerID})
		if err != nil {
			return fmt.Errorf("poll %w", err)
		}

		// this means no task is currently available for this worker, so we wait and poll again
		if !resp.HasTask {
			time.Sleep(PollInterval)
			continue
		}

		var payload taskPayload
		// unmarshal to get the structs of taskPayLoad
		if err := json.Unmarshal([]byte(resp.Task.Payload), &payload); err != nil {
			errmsg := fmt.Sprintf("failed to unmarshal task payload: %v", err)
			_, _ = brokerClient.Complete(ctx, &pb.CompleteRequest{
				TaskId:   resp.Task.Id,
				WorkerId: workerID,
				Error:    errmsg,
			})
			return fmt.Errorf("failed to unmarshal task payload: %w", err)
		}

		// brokerClient.Heartbeat(workerID, task.Id) every HeartbeatInterval.
		// Cancel it (via context or channel) after Complete/error.
		// a cancellable heartbeat
		heartbeatCtx, cancelHeartbeat := context.WithCancel(context.Background())
		go func() {
			ticker := time.NewTicker(HeartbeatInterval)
			defer ticker.Stop()

			for {
				select {
				case <-heartbeatCtx.Done():
					return
				case <-ticker.C:
					_, err := brokerClient.Heartbeat(ctx, &pb.HeartbeatRequest{
						WorkerId: workerID,
						TaskId:   resp.Task.Id,
					})
					if err != nil {
						log.Printf("heartbeat failed: %v", err)
					}
				}
			}
		}()

		embedResp, err := emb.embed(embedRequest{
			ChunkID: payload.ChunkID,
			Text:    payload.Text})
		// if error, call brokerClient.Complete with a non-empty error string and return
		if err != nil {
			cancelHeartbeat()
			// report failure and exit to let broker re-enqueue
			_, _ = brokerClient.Complete(ctx, &pb.CompleteRequest{
				TaskId:   resp.Task.Id,
				WorkerId: workerID,
				Error:    err.Error(),
			})
			return fmt.Errorf("embedding failed %w", err)
		}

		if err := upsertVector(ctx, qdrantClient, payload, embedResp.Vector); err != nil {
			cancelHeartbeat()
			_, _ = brokerClient.Complete(ctx, &pb.CompleteRequest{
				TaskId:   resp.Task.Id,
				WorkerId: workerID,
				Error:    err.Error(),
			})
			return fmt.Errorf("upsert vector failed %w", err)
		}

		// On any error above, call brokerClient.Complete with a non-empty error
		// string, then return (let the process exit so the broker re-enqueues).
		if _, err := brokerClient.Complete(ctx, &pb.CompleteRequest{
			TaskId:   resp.Task.Id,
			WorkerId: workerID,
			Error:    "",
		}); err != nil { // if complete itself fails, still log error, since task may or may not be done
			cancelHeartbeat()
			return fmt.Errorf("complete task failed %w", err)
		}
		cancelHeartbeat()

		time.Sleep(PollInterval)
	}
}

func main() {
	brokerAddr := flag.String("broker", "localhost:9000", "broker gRPC address")
	qdrantAddr := flag.String("qdrant", "localhost:6334", "qdrant gRPC address (port 6334)")
	embedderCmd := flag.String("embedder", "", "embedding subprocess command (e.g. 'python3 tools/embedder/embedder.py')")
	flag.Parse()

	if *embedderCmd == "" {
		log.Fatal("--embedder is required")
	}

	if err := run(*brokerAddr, *qdrantAddr, *embedderCmd); err != nil {
		log.Fatal(err)
	}
}
