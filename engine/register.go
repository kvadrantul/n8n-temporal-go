package engine

import (
	"go.temporal.io/sdk/activity"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/n8n-temporal-go/activities"
	"github.com/n8n-temporal-go/registry"
)

const (
	// DefaultWorkflowName is the registered Temporal workflow name.
	DefaultWorkflowName = "RunN8NWorkflow"
)

// RegisterEngine registers the n8n workflow engine on an existing Temporal worker.
// This is the primary integration API for teams with an existing Temporal platform.
//
// Usage:
//
//	w := worker.New(client, taskQueue, worker.Options{})
//	engine.RegisterEngine(w,
//	    engine.WithDispatchConfig(&engine.DispatchConfig{
//	        ChildWorkflowTypes: map[string]engine.ChildWorkflowConfig{
//	            "n8n-nodes-base.httpRequest": {WorkflowName: "HttpRequestWorkflow"},
//	        },
//	    }),
//	    engine.WithRegistry(myRegistry),
//	)
func RegisterEngine(w temporalworker.Worker, opts ...EngineOption) {
	cfg := applyOptions(opts...)

	// Register the Super Workflow with config captured via closure.
	w.RegisterWorkflowWithOptions(
		NewWorkflowFunc(cfg),
		workflow.RegisterOptions{Name: DefaultWorkflowName},
	)

	// Register noop fallback activity.
	w.RegisterActivityWithOptions(activities.NoopActivity, activity.RegisterOptions{
		Name: registry.ActivityNameFor("n8n-nodes-base.noOp"),
	})

	// Register custom activities from registry.
	if cfg.Registry != nil {
		for _, nodeType := range cfg.Registry.RegisteredTypes() {
			fn, _ := cfg.Registry.Lookup(nodeType)
			w.RegisterActivityWithOptions(fn, activity.RegisterOptions{
				Name: registry.ActivityNameFor(nodeType),
			})
		}
	}
}
