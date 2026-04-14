package engine

import (
	"time"

	"github.com/n8n-temporal-go/registry"
)

// EngineConfig holds configuration for the n8n workflow engine.
// It is captured at registration time via closure (Temporal-safe).
type EngineConfig struct {
	// DispatchConfig maps node types to child workflow dispatch settings.
	DispatchConfig *DispatchConfig

	// Registry is the activity registry. If nil, a default is used.
	Registry *registry.Registry

	// MaxLoopIterations is a safety guard for loop-aware traversal (default 1000).
	MaxLoopIterations int

	// DefaultActivityTimeout is the default timeout for activity execution (default 60s).
	DefaultActivityTimeout time.Duration
}

// DispatchConfig controls how non-logic nodes are dispatched.
type DispatchConfig struct {
	// ChildWorkflowTypes maps n8n node types to child workflow settings.
	// Nodes listed here are dispatched via workflow.ExecuteChildWorkflow
	// instead of workflow.ExecuteActivity.
	ChildWorkflowTypes map[string]ChildWorkflowConfig
}

// ChildWorkflowConfig describes how to invoke a child workflow for a given node type.
type ChildWorkflowConfig struct {
	// WorkflowName is the registered Temporal workflow name to invoke.
	WorkflowName string

	// TaskQueue is the Temporal task queue. Empty means use parent's task queue.
	TaskQueue string
}

// EngineOption is a functional option for configuring the engine.
type EngineOption func(*EngineConfig)

// WithDispatchConfig sets the dispatch configuration for child workflows.
func WithDispatchConfig(dc *DispatchConfig) EngineOption {
	return func(c *EngineConfig) {
		c.DispatchConfig = dc
	}
}

// WithRegistry sets the activity registry.
func WithRegistry(r *registry.Registry) EngineOption {
	return func(c *EngineConfig) {
		c.Registry = r
	}
}

// WithMaxLoopIterations sets the max loop iteration guard.
func WithMaxLoopIterations(n int) EngineOption {
	return func(c *EngineConfig) {
		c.MaxLoopIterations = n
	}
}

// WithDefaultActivityTimeout sets the default activity timeout.
func WithDefaultActivityTimeout(d time.Duration) EngineOption {
	return func(c *EngineConfig) {
		c.DefaultActivityTimeout = d
	}
}

// DefaultEngineConfig returns a config with sensible defaults.
func DefaultEngineConfig() *EngineConfig {
	return &EngineConfig{
		MaxLoopIterations:      1000,
		DefaultActivityTimeout: 60 * time.Second,
	}
}

// applyOptions merges functional options into a config.
func applyOptions(opts ...EngineOption) *EngineConfig {
	cfg := DefaultEngineConfig()
	for _, opt := range opts {
		opt(cfg)
	}
	return cfg
}
