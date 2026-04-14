package registry

import (
	"context"
	"testing"

	"github.com/n8n-temporal-go/manifest"
)

func TestRegistry_RegisterAndLookup(t *testing.T) {
	reg := NewRegistry()

	called := false
	reg.Register("n8n-nodes-base.httpRequest", func(ctx context.Context, input ActivityInput) (*ActivityOutput, error) {
		called = true
		return &ActivityOutput{
			Data: [][]manifest.NodeExecutionData{input.InputData},
		}, nil
	})

	fn, ok := reg.Lookup("n8n-nodes-base.httpRequest")
	if !ok {
		t.Fatal("expected to find httpRequest handler")
	}

	_, err := fn(context.Background(), ActivityInput{
		NodeType:  "n8n-nodes-base.httpRequest",
		InputData: []manifest.NodeExecutionData{{JSON: map[string]interface{}{"x": 1}}},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Error("activity function was not called")
	}
}

func TestRegistry_Fallback(t *testing.T) {
	reg := NewRegistry()

	fallbackCalled := false
	reg.SetFallback(func(ctx context.Context, input ActivityInput) (*ActivityOutput, error) {
		fallbackCalled = true
		return &ActivityOutput{}, nil
	})

	fn, ok := reg.Lookup("unknown.type")
	if !ok {
		t.Fatal("expected fallback to be returned")
	}

	fn(context.Background(), ActivityInput{})
	if !fallbackCalled {
		t.Error("fallback was not called")
	}
}

func TestRegistry_LookupMissing_NoFallback(t *testing.T) {
	reg := NewRegistry()

	_, ok := reg.Lookup("unknown.type")
	if ok {
		t.Error("expected not found without fallback")
	}
}

func TestRegistry_RegisteredTypes(t *testing.T) {
	reg := NewRegistry()
	reg.Register("type.a", func(ctx context.Context, input ActivityInput) (*ActivityOutput, error) {
		return nil, nil
	})
	reg.Register("type.b", func(ctx context.Context, input ActivityInput) (*ActivityOutput, error) {
		return nil, nil
	})

	types := reg.RegisteredTypes()
	if len(types) != 2 {
		t.Errorf("expected 2 types, got %d", len(types))
	}
}

func TestActivityNameFor(t *testing.T) {
	name := ActivityNameFor("n8n-nodes-base.httpRequest")
	if name != "n8n_n8n-nodes-base.httpRequest" {
		t.Errorf("expected 'n8n_n8n-nodes-base.httpRequest', got %q", name)
	}
}

func TestRegistry_MustLookup_Panics(t *testing.T) {
	reg := NewRegistry()

	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic from MustLookup")
		}
	}()

	reg.MustLookup("missing")
}
