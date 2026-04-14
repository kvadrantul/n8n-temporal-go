package engine

import (
	"testing"

	"github.com/n8n-temporal-go/manifest"
)

func TestExecuteIfNode_AllTrue(t *testing.T) {
	params := map[string]interface{}{
		"conditions": map[string]interface{}{
			"string": []interface{}{
				map[string]interface{}{
					"value1":    "status",
					"operation": "equals",
					"value2":    "active",
				},
			},
		},
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"status": "active"}},
	}

	outputs, err := ExecuteIfNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs) != 2 {
		t.Fatalf("expected 2 outputs, got %d", len(outputs))
	}
	if len(outputs[0]) != 1 {
		t.Errorf("expected 1 item in true output, got %d", len(outputs[0]))
	}
	if len(outputs[1]) != 0 {
		t.Errorf("expected 0 items in false output, got %d", len(outputs[1]))
	}
}

func TestExecuteIfNode_AllFalse(t *testing.T) {
	params := map[string]interface{}{
		"conditions": map[string]interface{}{
			"string": []interface{}{
				map[string]interface{}{
					"value1":    "status",
					"operation": "equals",
					"value2":    "inactive",
				},
			},
		},
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"status": "active"}},
	}

	outputs, err := ExecuteIfNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 0 {
		t.Errorf("expected 0 items in true output, got %d", len(outputs[0]))
	}
	if len(outputs[1]) != 1 {
		t.Errorf("expected 1 item in false output, got %d", len(outputs[1]))
	}
}

func TestExecuteIfNode_ContainsOperation(t *testing.T) {
	params := map[string]interface{}{
		"conditions": map[string]interface{}{
			"string": []interface{}{
				map[string]interface{}{
					"value1":    "email",
					"operation": "contains",
					"value2":    "@gmail",
				},
			},
		},
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"email": "user@gmail.com"}},
		{JSON: map[string]interface{}{"email": "user@yahoo.com"}},
	}

	outputs, err := ExecuteIfNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 1 {
		t.Errorf("expected 1 gmail item in true, got %d", len(outputs[0]))
	}
	if len(outputs[1]) != 1 {
		t.Errorf("expected 1 yahoo item in false, got %d", len(outputs[1]))
	}
}

func TestExecuteIfNode_NumericComparison(t *testing.T) {
	params := map[string]interface{}{
		"conditions": map[string]interface{}{
			"number": []interface{}{
				map[string]interface{}{
					"value1":    "age",
					"operation": "gt",
					"value2":    18.0,
				},
			},
		},
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"age": 25.0}},
		{JSON: map[string]interface{}{"age": 15.0}},
	}

	outputs, err := ExecuteIfNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 1 {
		t.Errorf("expected 1 adult in true, got %d", len(outputs[0]))
	}
	if len(outputs[1]) != 1 {
		t.Errorf("expected 1 minor in false, got %d", len(outputs[1]))
	}
}

func TestExecuteIfNode_NoConditions(t *testing.T) {
	params := map[string]interface{}{}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"x": 1}},
	}

	outputs, err := ExecuteIfNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// No conditions means all items pass.
	if len(outputs[0]) != 1 {
		t.Errorf("expected 1 item in true (no conditions), got %d", len(outputs[0]))
	}
}

func TestExecuteSwitchNode(t *testing.T) {
	params := map[string]interface{}{
		"rules": map[string]interface{}{
			"values": []interface{}{
				map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"leftValue":  "status",
							"operator":   "equals",
							"rightValue": "active",
						},
					},
				},
				map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"leftValue":  "status",
							"operator":   "equals",
							"rightValue": "pending",
						},
					},
				},
			},
		},
		"fallbackOutput": 2.0,
	}

	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"status": "active"}},
		{JSON: map[string]interface{}{"status": "pending"}},
		{JSON: map[string]interface{}{"status": "archived"}},
	}

	outputs, err := ExecuteSwitchNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs) != 3 {
		t.Fatalf("expected 3 outputs, got %d", len(outputs))
	}
	if len(outputs[0]) != 1 {
		t.Errorf("expected 1 active item in output 0, got %d", len(outputs[0]))
	}
	if len(outputs[1]) != 1 {
		t.Errorf("expected 1 pending item in output 1, got %d", len(outputs[1]))
	}
	if len(outputs[2]) != 1 {
		t.Errorf("expected 1 archived item in fallback, got %d", len(outputs[2]))
	}
}

func TestExecuteMergeNode_Append(t *testing.T) {
	params := map[string]interface{}{"mode": "append"}
	inputs := map[int][]manifest.NodeExecutionData{
		0: {{JSON: map[string]interface{}{"src": "A"}}},
		1: {{JSON: map[string]interface{}{"src": "B"}}},
	}

	outputs, err := ExecuteMergeNode(params, inputs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 2 {
		t.Errorf("expected 2 merged items, got %d", len(outputs[0]))
	}
}

func TestExecuteMergeNode_ChooseBranch(t *testing.T) {
	params := map[string]interface{}{"mode": "chooseBranch"}
	inputs := map[int][]manifest.NodeExecutionData{
		0: {},
		1: {{JSON: map[string]interface{}{"src": "B"}}},
	}

	outputs, err := ExecuteMergeNode(params, inputs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 1 {
		t.Errorf("expected 1 item from branch B, got %d", len(outputs[0]))
	}
	if outputs[0][0].JSON["src"] != "B" {
		t.Errorf("expected src 'B', got %v", outputs[0][0].JSON["src"])
	}
}

func TestExecuteNoOpNode(t *testing.T) {
	input := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"key": "val"}},
	}
	outputs := ExecuteNoOpNode(input)
	if len(outputs) != 1 {
		t.Fatalf("expected 1 output, got %d", len(outputs))
	}
	if len(outputs[0]) != 1 {
		t.Fatalf("expected 1 item, got %d", len(outputs[0]))
	}
	if outputs[0][0].JSON["key"] != "val" {
		t.Errorf("expected key 'val', got %v", outputs[0][0].JSON["key"])
	}
}

func TestExecuteTriggerNode(t *testing.T) {
	outputs := ExecuteTriggerNode()
	if len(outputs) != 1 {
		t.Fatalf("expected 1 output, got %d", len(outputs))
	}
	if len(outputs[0]) != 1 {
		t.Fatalf("expected 1 item, got %d", len(outputs[0]))
	}
}

func TestClassifyNode(t *testing.T) {
	tests := []struct {
		nodeType string
		expected NodeCategory
	}{
		{"n8n-nodes-base.if", CategoryLogic},
		{"n8n-nodes-base.switch", CategoryLogic},
		{"n8n-nodes-base.merge", CategoryLogic},
		{"n8n-nodes-base.noOp", CategoryLogic},
		{"n8n-nodes-base.manualTrigger", CategoryLogic},
		{"n8n-nodes-base.wait", CategoryWait},
		{"n8n-nodes-base.httpRequest", CategoryActivity},
		{"n8n-nodes-base.code", CategoryActivity},
		{"custom.myNode", CategoryActivity},
	}

	for _, tt := range tests {
		got := ClassifyNode(tt.nodeType)
		if got != tt.expected {
			t.Errorf("ClassifyNode(%q) = %d, want %d", tt.nodeType, got, tt.expected)
		}
	}
}

func TestClassifyNode_WithChildWorkflowConfig(t *testing.T) {
	dc := &DispatchConfig{
		ChildWorkflowTypes: map[string]ChildWorkflowConfig{
			"n8n-nodes-base.httpRequest": {WorkflowName: "HttpRequestWorkflow"},
			"custom.myIntegration":       {WorkflowName: "MyIntegrationWF", TaskQueue: "integrations"},
		},
	}

	// Logic nodes remain logic regardless of config.
	if got := classifyNodeWithConfig("n8n-nodes-base.if", dc); got != CategoryLogic {
		t.Errorf("If node should be Logic, got %d", got)
	}

	// Wait nodes remain wait regardless of config.
	if got := classifyNodeWithConfig("n8n-nodes-base.wait", dc); got != CategoryWait {
		t.Errorf("Wait node should be Wait, got %d", got)
	}

	// Configured types become child workflows.
	if got := classifyNodeWithConfig("n8n-nodes-base.httpRequest", dc); got != CategoryChildWorkflow {
		t.Errorf("httpRequest should be ChildWorkflow with config, got %d", got)
	}
	if got := classifyNodeWithConfig("custom.myIntegration", dc); got != CategoryChildWorkflow {
		t.Errorf("myIntegration should be ChildWorkflow with config, got %d", got)
	}

	// Unconfigured types fall back to activity.
	if got := classifyNodeWithConfig("n8n-nodes-base.code", dc); got != CategoryActivity {
		t.Errorf("code should be Activity (not in config), got %d", got)
	}

	// Without config, same types are activity.
	if got := classifyNodeWithConfig("n8n-nodes-base.httpRequest", nil); got != CategoryActivity {
		t.Errorf("httpRequest should be Activity without config, got %d", got)
	}
}

func TestEngineConfig_Defaults(t *testing.T) {
	cfg := DefaultEngineConfig()
	if cfg.MaxLoopIterations != 1000 {
		t.Errorf("expected max loop 1000, got %d", cfg.MaxLoopIterations)
	}
	if cfg.DefaultActivityTimeout.Seconds() != 60 {
		t.Errorf("expected 60s timeout, got %v", cfg.DefaultActivityTimeout)
	}
	if cfg.DispatchConfig != nil {
		t.Error("expected nil dispatch config by default")
	}
}

func TestEngineConfig_Options(t *testing.T) {
	dc := &DispatchConfig{
		ChildWorkflowTypes: map[string]ChildWorkflowConfig{
			"test": {WorkflowName: "TestWF"},
		},
	}
	cfg := applyOptions(
		WithDispatchConfig(dc),
		WithMaxLoopIterations(500),
	)
	if cfg.MaxLoopIterations != 500 {
		t.Errorf("expected 500, got %d", cfg.MaxLoopIterations)
	}
	if cfg.DispatchConfig == nil {
		t.Fatal("expected dispatch config")
	}
	if _, ok := cfg.DispatchConfig.ChildWorkflowTypes["test"]; !ok {
		t.Error("expected 'test' in child workflow types")
	}
}

func TestIsTriggerNode(t *testing.T) {
	if !IsTriggerNode("n8n-nodes-base.manualTrigger") {
		t.Error("manualTrigger should be a trigger")
	}
	if IsTriggerNode("n8n-nodes-base.httpRequest") {
		t.Error("httpRequest should not be a trigger")
	}
}

func TestExecutionState_SetAndGet(t *testing.T) {
	state := NewExecutionState()
	output := [][]manifest.NodeExecutionData{
		{{JSON: map[string]interface{}{"id": 1}}},
	}
	state.SetNodeOutput("Node1", output)

	got, ok := state.GetNodeOutput("Node1")
	if !ok {
		t.Fatal("expected to find Node1 output")
	}
	if len(got) != 1 || len(got[0]) != 1 {
		t.Fatal("unexpected output shape")
	}
	if got[0][0].JSON["id"] != 1 {
		t.Errorf("expected id 1, got %v", got[0][0].JSON["id"])
	}

	if state.NodeStatus["Node1"] != NodeStatusSuccess {
		t.Errorf("expected success status, got %v", state.NodeStatus["Node1"])
	}
}

func TestExecutionState_GetFirstOutputData(t *testing.T) {
	state := NewExecutionState()
	state.SetNodeOutput("X", [][]manifest.NodeExecutionData{
		{{JSON: map[string]interface{}{"key": "val"}}},
	})

	data, ok := state.GetFirstOutputData("X")
	if !ok {
		t.Fatal("expected data")
	}
	if data["key"] != "val" {
		t.Errorf("expected val, got %v", data["key"])
	}

	_, ok = state.GetFirstOutputData("Missing")
	if ok {
		t.Error("expected no data for missing node")
	}
}
