package workflows

import "time"

type StartRunRequest struct {
	WorkflowID      string
	Revision        int64
	TriggerNodeID   string
	Input           any
	ClientRequestID string
	CorrelationID   string
	ParentEventID   string
	ParentRunID     string
	EventChainDepth int
}

type StartRunResult struct {
	Run          WorkflowRun
	Started      bool
	Deduplicated bool
	Warnings     []string
}

type WorkflowRunDetail struct {
	Run      WorkflowRun
	NodeRuns []WorkflowNodeRun
}

type WorkflowNodeRunDetail struct {
	NodeRun  WorkflowNodeRun
	Attempts []WorkflowNodeAttempt
}

type WorkflowRunListOptions struct {
	WorkflowID  string
	Revision    int64
	Status      RunStatus
	TriggerID   string
	StartedFrom time.Time
	StartedTo   time.Time
	Offset      int
	Limit       int
}

type WorkflowRunListResult struct {
	Runs       []WorkflowRun
	TotalCount int
	HasMore    bool
	NextOffset int
}
