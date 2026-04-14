package expr

import (
	"testing"

	"github.com/n8n-temporal-go/manifest"
)

// mockState implements NodeOutputProvider for testing.
type mockState struct {
	outputs map[string][][]manifest.NodeExecutionData
}

func (m *mockState) GetNodeOutput(name string) ([][]manifest.NodeExecutionData, bool) {
	out, ok := m.outputs[name]
	return out, ok
}

func TestResolveParams_NoExpressions(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"url":    "https://example.com",
		"method": "GET",
		"count":  42.0,
	}

	result, err := r.ResolveParams(params, &mockState{}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["url"] != "https://example.com" {
		t.Errorf("expected url unchanged, got %v", result["url"])
	}
	if result["count"] != 42.0 {
		t.Errorf("expected count 42.0, got %v", result["count"])
	}
}

func TestResolveParams_JsonRef(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"value": `{{ $json["name"] }}`,
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"name": "Alice", "age": 30.0}},
	}

	result, err := r.ResolveParams(params, &mockState{}, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["value"] != "Alice" {
		t.Errorf("expected 'Alice', got %v", result["value"])
	}
}

func TestResolveParams_NodeRef(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"id": `{{ $node["HTTP Request"].json["userId"] }}`,
	}
	state := &mockState{
		outputs: map[string][][]manifest.NodeExecutionData{
			"HTTP Request": {
				{{JSON: map[string]interface{}{"userId": 42.0, "status": "ok"}}},
			},
		},
	}

	result, err := r.ResolveParams(params, state, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["id"] != 42.0 {
		t.Errorf("expected 42.0, got %v (type %T)", result["id"], result["id"])
	}
}

func TestResolveParams_StringInterpolation(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"url": `https://api.example.com/users/{{ $json["id"] }}/profile`,
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"id": 123.0}},
	}

	result, err := r.ResolveParams(params, &mockState{}, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := "https://api.example.com/users/123/profile"
	if result["url"] != expected {
		t.Errorf("expected %q, got %v", expected, result["url"])
	}
}

func TestResolveParams_NestedAccess(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"city": `{{ $json["address"]["city"] }}`,
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{
			"address": map[string]interface{}{
				"city":    "Moscow",
				"country": "RU",
			},
		}},
	}

	result, err := r.ResolveParams(params, &mockState{}, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["city"] != "Moscow" {
		t.Errorf("expected 'Moscow', got %v", result["city"])
	}
}

func TestResolveParams_N8nEqualsPrefix(t *testing.T) {
	r := NewResolver()
	// n8n often prefixes expressions with =
	params := map[string]interface{}{
		"value": `{{ =$json["status"] }}`,
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"status": "active"}},
	}

	result, err := r.ResolveParams(params, &mockState{}, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["value"] != "active" {
		t.Errorf("expected 'active', got %v", result["value"])
	}
}

func TestResolveParams_MissingNode(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"val": `{{ $node["Missing"].json["x"] }}`,
	}

	_, err := r.ResolveParams(params, &mockState{outputs: map[string][][]manifest.NodeExecutionData{}}, nil)
	if err == nil {
		t.Fatal("expected error for missing node reference")
	}
}

func TestResolveParams_MissingField_ReturnsNil(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"val": `{{ $json["nonexistent"] }}`,
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"other": "data"}},
	}

	result, err := r.ResolveParams(params, &mockState{}, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["val"] != nil {
		t.Errorf("expected nil for missing field, got %v", result["val"])
	}
}

func TestResolveParams_RecursiveMap(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"config": map[string]interface{}{
			"name": `{{ $json["name"] }}`,
			"nested": map[string]interface{}{
				"id": `{{ $json["id"] }}`,
			},
		},
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"name": "Test", "id": 1.0}},
	}

	result, err := r.ResolveParams(params, &mockState{}, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	config := result["config"].(map[string]interface{})
	if config["name"] != "Test" {
		t.Errorf("expected 'Test', got %v", config["name"])
	}
	nested := config["nested"].(map[string]interface{})
	if nested["id"] != 1.0 {
		t.Errorf("expected 1.0, got %v", nested["id"])
	}
}

func TestResolveParams_DotNotation(t *testing.T) {
	r := NewResolver()
	params := map[string]interface{}{
		"val": `{{ $json.name }}`,
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"name": "Bob"}},
	}

	result, err := r.ResolveParams(params, &mockState{}, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["val"] != "Bob" {
		t.Errorf("expected 'Bob', got %v", result["val"])
	}
}
