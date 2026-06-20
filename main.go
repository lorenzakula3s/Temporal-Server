package main

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// WorkflowStatus represents the status of a workflow execution.
type WorkflowStatus int

const (
	StatusRunning WorkflowStatus = iota
	StatusContinuedAsNew
	StatusCompleted
)

// QueryRejectCondition represents when a query should be rejected.
type QueryRejectCondition int

const (
	QueryRejectConditionNone QueryRejectCondition = iota
	QueryRejectConditionNotOpen
	QueryRejectConditionNotCompletedCleanly
)

// ConsistencyLevel represents the query consistency level.
type ConsistencyLevel int

const (
	ConsistencyLevelEventual ConsistencyLevel = iota
	ConsistencyLevelStrong
)

// MutableState represents the mutable state of a workflow run.
type MutableState struct {
	mu                         sync.RWMutex
	WorkflowID                 string
	RunID                      string
	Status                     WorkflowStatus
	NewRunID                   string
	StateData                  string
	FirstWorkflowTaskScheduled bool
}

// QueryRequest represents a query request.
type QueryRequest struct {
	WorkflowID           string
	RunID                string // Optional
	QueryType            string
	QueryRejectCondition QueryRejectCondition
	ConsistencyLevel     ConsistencyLevel
}

// QueryResponse represents the response of a query.
type QueryResponse struct {
	Result string
	Error  error
}

// HistoryService manages workflow mutable states and handles queries.
type HistoryService struct {
	mu             sync.RWMutex
	activeRuns     map[string]string          // WorkflowID -> Current RunID
	mutableStates  map[string]*MutableState   // RunID -> MutableState
	namespaceCache map[string]string          // Simulates namespace cache for current runs
}

func NewHistoryService() *HistoryService {
	return &HistoryService{
		activeRuns:     make(map[string]string),
		mutableStates:  make(map[string]*MutableState),
		namespaceCache: make(map[string]string),
	}
}

func (s *HistoryService) RegisterWorkflowRun(ms *MutableState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mutableStates[ms.RunID] = ms
	s.activeRuns[ms.WorkflowID] = ms.RunID
	s.namespaceCache[ms.WorkflowID] = ms.RunID
}

// ErrWorkflowClosedAndContinued indicates the workflow run is closed and continued as new.
type ErrWorkflowClosedAndContinued struct {
	NewRunID string
}

func (e *ErrWorkflowClosedAndContinued) Error() string {
	return fmt.Sprintf("workflow closed and continued as new, new run ID: %s", e.NewRunID)
}

// QueryWorkflow executes a query on a workflow execution.
func (s *HistoryService) QueryWorkflow(req QueryRequest) (*QueryResponse, error) {
	s.mu.RLock()
	runID := req.RunID
	if runID == "" {
		// Resolve latest RunID from namespace cache / active runs
		runID = s.namespaceCache[req.WorkflowID]
	}
	ms, exists := s.mutableStates[runID]
	s.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("workflow execution not found for RunID: %s", runID)
	}

	ms.mu.RLock()
	status := ms.Status
	newRunID := ms.NewRunID
	ms.mu.RUnlock()

	// 1. Detect if the target run has been continued as new
	if status == StatusContinuedAsNew && newRunID != "" {
		// Transparently route the query to the new RunID or return a retryable error.
		fmt.Printf("[HistoryService] Run %s continued as new. Redirecting query to %s\n", runID, newRunID)
		req.RunID = newRunID
		return s.QueryWorkflow(req)
	}

	// 2. If the query is routed to the new run before its first workflow task is scheduled/completed,
	// respect the specified QueryRejectCondition and consistency level.
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	if !ms.FirstWorkflowTaskScheduled {
		if req.QueryRejectCondition == QueryRejectConditionNotOpen {
			return nil, errors.New("query rejected: workflow task not scheduled yet")
		}
		// If consistency level is Strong, we buffer/block until the first workflow task is scheduled.
		if req.ConsistencyLevel == ConsistencyLevelStrong {
			fmt.Printf("[HistoryService] Run %s has not scheduled first task. Buffering query...\n", ms.RunID)
			ms.mu.RUnlock()
			// Simulate waiting/buffering
			for i := 0; i < 10; i++ {
				time.Sleep(50 * time.Millisecond)
				ms.mu.RLock()
				if ms.FirstWorkflowTaskScheduled {
					break
				}
				ms.mu.RUnlock()
			}
			ms.mu.RLock()
			if !ms.FirstWorkflowTaskScheduled {
				ms.mu.RUnlock()
				return nil, errors.New("query timed out waiting for first workflow task to be scheduled")
			}
		}
	}

	return &QueryResponse{
		Result: ms.StateData,
	}, nil
}

func main() {
	fmt.Println("Starting Temporal-Server Query Redirection Demo...")

	service := NewHistoryService()

	// Create Run 1 (which will be continued as new)
	run1 := &MutableState{
		WorkflowID:                 "workflow-1",
		RunID:                      "run-1",
		Status:                     StatusRunning,
		StateData:                  "state-from-run-1",
		FirstWorkflowTaskScheduled: true,
	}
	service.RegisterWorkflowRun(run1)

	// Simulate ContinueAsNew operation
	run1.mu.Lock()
	run1.Status = StatusContinuedAsNew
	run1.NewRunID = "run-2"
	run1.mu.Unlock()

	// Create Run 2 (the new run)
	run2 := &MutableState{
		WorkflowID:                 "workflow-1",
		RunID:                      "run-2",
		Status:                     StatusRunning,
		StateData:                  "state-from-run-2",
		FirstWorkflowTaskScheduled: false, // Not scheduled yet
	}
	service.RegisterWorkflowRun(run2)

	// Query immediately after ContinueAsNew, targeting run-1 (or without RunID, which defaults to run-1 if cache is stale)
	fmt.Println("\n--- Test Case 1: Querying run-1 (stale run) with QueryRejectConditionNotOpen ---")
	req1 := QueryRequest{
		WorkflowID:           "workflow-1",
		RunID:                "run-1",
		QueryType:            "get_state",
		QueryRejectCondition: QueryRejectConditionNotOpen,
		ConsistencyLevel:     ConsistencyLevelEventual,
	}
	resp1, err1 := service.QueryWorkflow(req1)
	if err1 != nil {
		fmt.Printf("Query failed as expected: %v\n", err1)
	} else {
		fmt.Printf("Query succeeded: %s\n", resp1.Result)
	}

	fmt.Println("\n--- Test Case 2: Querying run-1 with Strong Consistency (buffering until task scheduled) ---")
	// Start a goroutine to simulate scheduling the first workflow task on run-2 after a short delay
	go func() {
		time.Sleep(150 * time.Millisecond)
		run2.mu.Lock()
		run2.FirstWorkflowTaskScheduled = true
		run2.mu.Unlock()
		fmt.Println("[Worker] First workflow task scheduled for run-2")
	}()

	req2 := QueryRequest{
		WorkflowID:           "workflow-1",
		RunID:                "run-1",
		QueryType:            "get_state",
		QueryRejectCondition: QueryRejectConditionNone,
		ConsistencyLevel:     ConsistencyLevelStrong,
	}
	resp2, err2 := service.QueryWorkflow(req2)
	if err2 != nil {
		fmt.Printf("Query failed: %v\n", err2)
	} else {
		fmt.Printf("Query succeeded with result: %s\n", resp2.Result)
	}
}
