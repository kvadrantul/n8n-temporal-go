package engine

import (
	"github.com/n8n-temporal-go/manifest"
)

// NodeStatus represents the execution status of a node.
type NodeStatus string

const (
	NodeStatusPending NodeStatus = "pending"
	NodeStatusRunning NodeStatus = "running"
	NodeStatusSuccess NodeStatus = "success"
	NodeStatusError   NodeStatus = "error"
	NodeStatusSkipped NodeStatus = "skipped"
)

// ExecutionState holds the runtime state of a workflow execution.
// It tracks all node outputs, statuses, and execution order.
type ExecutionState struct {
	// NodeOutputs maps node name → [outputIndex][items].
	NodeOutputs map[string][][]manifest.NodeExecutionData

	// NodeStatus tracks per-node execution status.
	NodeStatus map[string]NodeStatus

	// ExecutionOrder records the order in which nodes were executed.
	ExecutionOrder []string

	// Errors stores per-node errors for diagnostics.
	Errors map[string]string
}

// NewExecutionState creates an empty execution state.
func NewExecutionState() *ExecutionState {
	return &ExecutionState{
		NodeOutputs:    make(map[string][][]manifest.NodeExecutionData),
		NodeStatus:     make(map[string]NodeStatus),
		ExecutionOrder: make([]string, 0),
		Errors:         make(map[string]string),
	}
}

// SetNodeOutput stores output data for a node.
func (s *ExecutionState) SetNodeOutput(nodeName string, outputs [][]manifest.NodeExecutionData) {
	s.NodeOutputs[nodeName] = outputs
	s.NodeStatus[nodeName] = NodeStatusSuccess
	s.ExecutionOrder = append(s.ExecutionOrder, nodeName)
}

// SetNodeError records an error for a node.
func (s *ExecutionState) SetNodeError(nodeName string, err error) {
	s.NodeStatus[nodeName] = NodeStatusError
	s.Errors[nodeName] = err.Error()
	s.ExecutionOrder = append(s.ExecutionOrder, nodeName)
}

// SetNodeSkipped marks a node as skipped.
func (s *ExecutionState) SetNodeSkipped(nodeName string) {
	s.NodeStatus[nodeName] = NodeStatusSkipped
}

// GetNodeOutput retrieves stored output for a node.
func (s *ExecutionState) GetNodeOutput(nodeName string) ([][]manifest.NodeExecutionData, bool) {
	out, ok := s.NodeOutputs[nodeName]
	return out, ok
}

// GetFirstOutputData is a convenience method that returns the first item
// from the first output of a node (the most common access pattern).
func (s *ExecutionState) GetFirstOutputData(nodeName string) (map[string]interface{}, bool) {
	out, ok := s.NodeOutputs[nodeName]
	if !ok || len(out) == 0 || len(out[0]) == 0 {
		return nil, false
	}
	return out[0][0].JSON, true
}

// ExecutionResult is the final output of a workflow execution.
type ExecutionResult struct {
	// Status indicates whether the workflow completed successfully.
	Status string `json:"status"`

	// NodeOutputs contains all node outputs keyed by node name.
	NodeOutputs map[string][][]manifest.NodeExecutionData `json:"nodeOutputs"`

	// ExecutionOrder records the order nodes were executed.
	ExecutionOrder []string `json:"executionOrder"`

	// Errors contains any per-node errors.
	Errors map[string]string `json:"errors,omitempty"`
}
