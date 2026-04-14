package registry

import (
	"context"
	"fmt"
	"sync"

	"github.com/n8n-temporal-go/manifest"
)

// ActivityInput is the input passed to every registered activity function.
type ActivityInput struct {
	NodeType    string                          `json:"nodeType"`
	NodeName    string                          `json:"nodeName"`
	Parameters  map[string]interface{}          `json:"parameters"`
	Credentials map[string]manifest.CredentialRef `json:"credentials,omitempty"`
	InputData   []manifest.NodeExecutionData    `json:"inputData"`
}

// ActivityOutput is the output returned by activity functions.
type ActivityOutput struct {
	Data [][]manifest.NodeExecutionData `json:"data"`
}

// ActivityFunc is the signature for all registered activity handlers.
type ActivityFunc func(ctx context.Context, input ActivityInput) (*ActivityOutput, error)

// Registry maps n8n node type strings to Go activity functions.
type Registry struct {
	mu        sync.RWMutex
	handlers  map[string]ActivityFunc
	fallback  ActivityFunc
}

// NewRegistry creates an empty activity registry.
func NewRegistry() *Registry {
	return &Registry{
		handlers: make(map[string]ActivityFunc),
	}
}

// Register maps an n8n node type to an activity function.
func (r *Registry) Register(nodeType string, fn ActivityFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[nodeType] = fn
}

// SetFallback sets a default handler for unknown node types.
func (r *Registry) SetFallback(fn ActivityFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fallback = fn
}

// Lookup returns the activity function for a node type.
// Falls back to the fallback handler if no specific handler is registered.
func (r *Registry) Lookup(nodeType string) (ActivityFunc, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if fn, ok := r.handlers[nodeType]; ok {
		return fn, true
	}
	if r.fallback != nil {
		return r.fallback, true
	}
	return nil, false
}

// MustLookup returns the activity function or panics if not found.
// Use at worker startup time to validate all required activities are registered.
func (r *Registry) MustLookup(nodeType string) ActivityFunc {
	fn, ok := r.Lookup(nodeType)
	if !ok {
		panic(fmt.Sprintf("registry: no activity registered for node type %q", nodeType))
	}
	return fn
}

// ActivityNameFor returns the Temporal activity name for an n8n node type.
// This is the name used when calling workflow.ExecuteActivity.
func ActivityNameFor(nodeType string) string {
	return "n8n_" + nodeType
}

// RegisteredTypes returns all currently registered node types.
func (r *Registry) RegisteredTypes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	types := make([]string, 0, len(r.handlers))
	for t := range r.handlers {
		types = append(types, t)
	}
	return types
}
