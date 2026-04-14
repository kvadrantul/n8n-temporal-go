package worker

import (
	"fmt"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	temporalworker "go.temporal.io/sdk/worker"

	"github.com/n8n-temporal-go/activities"
	"github.com/n8n-temporal-go/engine"
	"github.com/n8n-temporal-go/registry"
)

const (
	// DefaultTaskQueue is the default Temporal task queue for n8n workflows.
	DefaultTaskQueue = "n8n-workflow-engine"

	// WorkflowName is the registered name of the Super Workflow.
	WorkflowName = "RunN8NWorkflow"
)

// Config holds worker configuration.
type Config struct {
	// TemporalAddress is the Temporal server address (default: localhost:7233).
	TemporalAddress string

	// TaskQueue is the Temporal task queue name.
	TaskQueue string

	// Registry is the activity registry to use. If nil, a default is created.
	Registry *registry.Registry
}

// New creates and configures a Temporal worker with the n8n workflow engine.
func New(cfg Config) (temporalworker.Worker, client.Client, error) {
	if cfg.TemporalAddress == "" {
		cfg.TemporalAddress = "localhost:7233"
	}
	if cfg.TaskQueue == "" {
		cfg.TaskQueue = DefaultTaskQueue
	}

	// Create Temporal client.
	c, err := client.Dial(client.Options{
		HostPort: cfg.TemporalAddress,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("worker: dial temporal: %w", err)
	}

	// Set up registry with defaults.
	reg := cfg.Registry
	if reg == nil {
		reg = DefaultRegistry()
	}

	// Create Temporal worker.
	w := temporalworker.New(c, cfg.TaskQueue, temporalworker.Options{})

	// Register the Super Workflow.
	w.RegisterWorkflow(engine.RunN8NWorkflow)

	// Register noop fallback activity.
	w.RegisterActivityWithOptions(activities.NoopActivity, activity.RegisterOptions{
		Name: registry.ActivityNameFor("n8n-nodes-base.noOp"),
	})

	// Register each custom activity handler from the registry.
	for _, nodeType := range reg.RegisteredTypes() {
		fn, _ := reg.Lookup(nodeType)
		w.RegisterActivityWithOptions(fn, activity.RegisterOptions{
			Name: registry.ActivityNameFor(nodeType),
		})
	}

	return w, c, nil
}

// DefaultRegistry creates a registry with built-in activity handlers.
func DefaultRegistry() *registry.Registry {
	reg := registry.NewRegistry()
	reg.SetFallback(activities.NoopActivity)
	return reg
}
