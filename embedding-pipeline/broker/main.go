// Broker — embedding pipeline task broker.
//

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "github.com/Guanc27/distrib-sys/embedding-pipeline/proto"

	"github.com/google/uuid"
	"google.golang.org/grpc"
)

// ──────────────────────────────────────────────────────────────────────────────
// Tunable constants
// ──────────────────────────────────────────────────────────────────────────────

const (
	TaskTimeout   = 10 * time.Second
	CheckInterval = 5 * time.Second
)

// ──────────────────────────────────────────────────────────────────────────────
// Types
// ──────────────────────────────────────────────────────────────────────────────

type inFlightEntry struct {
	task          *pb.Task
	workerID      string
	lastHeartbeat time.Time
}

type brokerServer struct {
	pb.UnimplementedBrokerServer

	mu       sync.Mutex
	pending  []*pb.Task                // tasks waiting to be assigned
	inflight map[string]*inFlightEntry // task_id → entry
	errors   map[string]string         // task_id → error string (empty = success)
	done     map[string]bool           // task_id → completed?
}

func newBrokerServer() *brokerServer {
	return &brokerServer{
		inflight: make(map[string]*inFlightEntry),
		errors:   make(map[string]string),
		done:     make(map[string]bool),
	}
}

// ──────────────────────────────────────────────────────────────────────────────
// RPC handlers
// ──────────────────────────────────────────────────────────────────────────────

// Submit enqueues a new task and returns its assigned ID.
func (s *brokerServer) Submit(_ context.Context, req *pb.SubmitRequest) (*pb.SubmitResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	UUID := uuid.New().String()
	task := &pb.Task{
		Id:      UUID,
		Payload: req.Payload,
	}
	s.pending = append(s.pending, task)
	return &pb.SubmitResponse{TaskId: UUID}, nil
}

// Poll returns one pending task to the calling worker, or has_task=false if
// the queue is empty.
func (s *brokerServer) Poll(_ context.Context, req *pb.PollRequest) (*pb.PollResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.pending) == 0 {
		return &pb.PollResponse{HasTask: false}, nil
	}

	// dequeue head of pending tasks
	Task := s.pending[0]
	s.pending = s.pending[1:]

	s.inflight[Task.Id] = &inFlightEntry{
		task:  Task,
		workerID:    req.WorkerId,
		lastHeartbeat: time.Now(),
	}

	return &pb.PollResponse{
		HasTask: true,
		Task:  Task, // should be &?
	}, nil
}

// Complete records that a worker finished a task (successfully or with error).
func (s *brokerServer) Complete(_ context.Context, req *pb.CompleteRequest) (*pb.CompleteResponse, error) {
	// If task_id is unknown or already done, treat as a no-op (return ok=true).
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.inflight[req.TaskId]
	if !ok {
		return &pb.CompleteResponse{Ok: true}, nil
	}

	// record completion and err status
	s.done[req.TaskId] = true
	s.errors[req.TaskId] = req.Error

	// remove from inflight
	delete(s.inflight, req.TaskId)

	return &pb.CompleteResponse{Ok: true}, nil

}

// GetResult reports whether a task is done and, if so, any error.
func (s *brokerServer) GetResult(_ context.Context, req *pb.GetResultRequest) (*pb.GetResultResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	done, ok := s.done[req.TaskId]
	if !ok {
		return &pb.GetResultResponse{Done: false}, nil // no need for error msg
	}

	return &pb.GetResultResponse{
		Done:  done,
		Error: s.errors[req.TaskId],
	}, nil

}

// ──────────────────────────────────────────────────────────────────────────────
// RPC handlers
// ──────────────────────────────────────────────────────────────────────────────

// Heartbeat updates the last-seen timestamp for an in-flight task so the broker
// knows the worker is still alive.
func (s *brokerServer) Heartbeat(_ context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.inflight[req.TaskId]
	if !ok {
		return &pb.HeartbeatResponse{Ok: false}, nil
	}

	// worker send heartbeat for broker to know its alive
	entry.lastHeartbeat = time.Now()
	return &pb.HeartbeatResponse{Ok: true}, nil
}

// reEnqueueStalled is the background goroutine that scans inflight tasks and
// moves any that have not sent a heartbeat within TaskTimeout back to pending.
func (s *brokerServer) reEnqueueStalled() {
	// For entries where time.Since(e.lastHeartbeat) > TaskTimeout, delete from
	// inflight and prepend to pending (so they are picked up promptly).
	ticker := time.NewTicker(CheckInterval)
	for range ticker.C {
		s.mu.Lock()
		for taskID, entry := range s.inflight {
			if time.Since(entry.lastHeartbeat) > TaskTimeout {
				// move back to pending cuz worker prolly dead
				s.pending = append([]*pb.Task{entry.task}, s.pending...) // unpacks elements
				delete(s.inflight, taskID)
			}
		}
		s.mu.Unlock()
	}
}

// ──────────────────────────────────────────────────────────────────────────────
// gRPC server wiring
// ──────────────────────────────────────────────────────────────────────────────

func main() {
	port := flag.Int("port", 9000, "port to listen on")
	flag.Parse()

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	srv := grpc.NewServer()
	bs := newBrokerServer()

	go bs.reEnqueueStalled()

	pb.RegisterBrokerServer(srv, bs)
	log.Printf("broker listening on :%d", *port)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
