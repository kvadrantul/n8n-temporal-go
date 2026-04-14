package engine

import (
	"testing"

	"github.com/n8n-temporal-go/dag"
	"github.com/n8n-temporal-go/manifest"
)

// --- Filter tests ---

func TestExecuteFilterNode_KeepMatching(t *testing.T) {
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
		{JSON: map[string]interface{}{"status": "active", "name": "Alice"}},
		{JSON: map[string]interface{}{"status": "inactive", "name": "Bob"}},
		{JSON: map[string]interface{}{"status": "active", "name": "Charlie"}},
	}

	outputs, err := ExecuteFilterNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs) != 2 {
		t.Fatalf("expected 2 outputs, got %d", len(outputs))
	}
	if len(outputs[0]) != 2 {
		t.Errorf("expected 2 kept items, got %d", len(outputs[0]))
	}
	if len(outputs[1]) != 1 {
		t.Errorf("expected 1 discarded item, got %d", len(outputs[1]))
	}
}

// --- Set tests ---

func TestExecuteSetNode_AddFields(t *testing.T) {
	params := map[string]interface{}{
		"assignments": map[string]interface{}{
			"assignments": []interface{}{
				map[string]interface{}{"name": "category", "value": "premium"},
				map[string]interface{}{"name": "score", "value": 100.0},
			},
		},
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"name": "Alice"}},
	}

	outputs, err := ExecuteSetNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 1 {
		t.Fatalf("expected 1 item, got %d", len(outputs[0]))
	}
	item := outputs[0][0].JSON
	if item["name"] != "Alice" {
		t.Errorf("expected name Alice, got %v", item["name"])
	}
	if item["category"] != "premium" {
		t.Errorf("expected category premium, got %v", item["category"])
	}
	if item["score"] != 100.0 {
		t.Errorf("expected score 100, got %v", item["score"])
	}
}

func TestExecuteSetNode_RemoveOtherFields(t *testing.T) {
	params := map[string]interface{}{
		"removeOtherFields": true,
		"assignments": map[string]interface{}{
			"assignments": []interface{}{
				map[string]interface{}{"name": "id", "value": "123"},
			},
		},
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"name": "Alice", "email": "a@b.com"}},
	}

	outputs, err := ExecuteSetNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	item := outputs[0][0].JSON
	if item["id"] != "123" {
		t.Errorf("expected id 123, got %v", item["id"])
	}
	if _, ok := item["name"]; ok {
		t.Error("expected 'name' to be removed")
	}
	if _, ok := item["email"]; ok {
		t.Error("expected 'email' to be removed")
	}
}

func TestExecuteSetNode_RemoveFields(t *testing.T) {
	params := map[string]interface{}{
		"removeFields": "email, phone",
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"name": "Alice", "email": "a@b.com", "phone": "123"}},
	}

	outputs, err := ExecuteSetNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	item := outputs[0][0].JSON
	if item["name"] != "Alice" {
		t.Errorf("expected name Alice")
	}
	if _, ok := item["email"]; ok {
		t.Error("expected email removed")
	}
	if _, ok := item["phone"]; ok {
		t.Error("expected phone removed")
	}
}

// --- ItemLists tests ---

func TestExecuteItemListsNode_Sort(t *testing.T) {
	params := map[string]interface{}{
		"operation": "sort",
		"sortFieldsUi": map[string]interface{}{
			"sortField": []interface{}{
				map[string]interface{}{"fieldName": "age", "order": "ascending"},
			},
		},
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"name": "Charlie", "age": 30.0}},
		{JSON: map[string]interface{}{"name": "Alice", "age": 25.0}},
		{JSON: map[string]interface{}{"name": "Bob", "age": 35.0}},
	}

	outputs, err := ExecuteItemListsNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 3 {
		t.Fatalf("expected 3 items, got %d", len(outputs[0]))
	}
	if outputs[0][0].JSON["name"] != "Alice" {
		t.Errorf("expected Alice first (youngest), got %v", outputs[0][0].JSON["name"])
	}
	if outputs[0][2].JSON["name"] != "Bob" {
		t.Errorf("expected Bob last (oldest), got %v", outputs[0][2].JSON["name"])
	}
}

func TestExecuteItemListsNode_Limit(t *testing.T) {
	params := map[string]interface{}{
		"operation": "limit",
		"maxItems":  2.0,
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"i": 1}},
		{JSON: map[string]interface{}{"i": 2}},
		{JSON: map[string]interface{}{"i": 3}},
	}

	outputs, err := ExecuteItemListsNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 2 {
		t.Errorf("expected 2 items, got %d", len(outputs[0]))
	}
}

func TestExecuteItemListsNode_RemoveDuplicates(t *testing.T) {
	params := map[string]interface{}{
		"operation":      "removeDuplicates",
		"fieldToCompare": "email",
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"email": "a@b.com", "name": "Alice"}},
		{JSON: map[string]interface{}{"email": "c@d.com", "name": "Bob"}},
		{JSON: map[string]interface{}{"email": "a@b.com", "name": "Alice2"}},
	}

	outputs, err := ExecuteItemListsNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 2 {
		t.Errorf("expected 2 unique items, got %d", len(outputs[0]))
	}
}

func TestExecuteItemListsNode_SplitOut(t *testing.T) {
	params := map[string]interface{}{
		"operation":       "splitOut",
		"fieldToSplitOut": "tags",
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"name": "Alice", "tags": []interface{}{"a", "b", "c"}}},
	}

	outputs, err := ExecuteItemListsNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 3 {
		t.Errorf("expected 3 split items, got %d", len(outputs[0]))
	}
	if outputs[0][0].JSON["tags"] != "a" {
		t.Errorf("expected first tag 'a', got %v", outputs[0][0].JSON["tags"])
	}
}

func TestExecuteItemListsNode_Summarize(t *testing.T) {
	params := map[string]interface{}{
		"operation":        "summarize",
		"aggregation":      "sum",
		"fieldToSummarize": "amount",
	}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"amount": 10.0}},
		{JSON: map[string]interface{}{"amount": 20.0}},
		{JSON: map[string]interface{}{"amount": 30.0}},
	}

	outputs, err := ExecuteItemListsNode(params, inputData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs[0]) != 1 {
		t.Fatalf("expected 1 summary item, got %d", len(outputs[0]))
	}
	if outputs[0][0].JSON["sum"] != 60.0 {
		t.Errorf("expected sum 60, got %v", outputs[0][0].JSON["sum"])
	}
}

// --- CompareDatasets tests ---

func TestExecuteCompareDatasets(t *testing.T) {
	params := map[string]interface{}{
		"mergeByField": "id",
	}
	inputs := map[int][]manifest.NodeExecutionData{
		0: { // Dataset A
			{JSON: map[string]interface{}{"id": "1", "name": "Alice"}},
			{JSON: map[string]interface{}{"id": "2", "name": "Bob"}},
			{JSON: map[string]interface{}{"id": "3", "name": "Charlie"}},
		},
		1: { // Dataset B
			{JSON: map[string]interface{}{"id": "2", "name": "Bob"}},
			{JSON: map[string]interface{}{"id": "3", "name": "Charlie_Updated"}},
			{JSON: map[string]interface{}{"id": "4", "name": "Diana"}},
		},
	}

	outputs, err := ExecuteCompareDatasets(params, inputs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outputs) != 4 {
		t.Fatalf("expected 4 outputs, got %d", len(outputs))
	}

	// output[0] = inAOnly (id=1)
	if len(outputs[0]) != 1 {
		t.Errorf("expected 1 in A only, got %d", len(outputs[0]))
	}
	// output[1] = same (id=2, same name)
	if len(outputs[1]) != 1 {
		t.Errorf("expected 1 same, got %d", len(outputs[1]))
	}
	// output[2] = different (id=3, different name)
	if len(outputs[2]) != 1 {
		t.Errorf("expected 1 different, got %d", len(outputs[2]))
	}
	// output[3] = inBOnly (id=4)
	if len(outputs[3]) != 1 {
		t.Errorf("expected 1 in B only, got %d", len(outputs[3]))
	}
}

// --- SplitInBatches tests ---

func TestExecuteSplitInBatches_FirstBatch(t *testing.T) {
	wf := &manifest.Workflow{
		ID:   "test",
		Name: "test",
		Nodes: []manifest.Node{
			{ID: "1", Name: "Split", Type: "n8n-nodes-base.splitInBatches", Position: [2]float64{0, 0}, Parameters: map[string]interface{}{}},
		},
	}
	g, _ := dag.BuildGraph(wf)
	w := dag.NewWalker(g, wf)

	params := map[string]interface{}{"batchSize": 3.0}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"i": 1}},
		{JSON: map[string]interface{}{"i": 2}},
		{JSON: map[string]interface{}{"i": 3}},
		{JSON: map[string]interface{}{"i": 4}},
		{JSON: map[string]interface{}{"i": 5}},
	}

	outputs, err := ExecuteSplitInBatches(params, inputData, w, "Split")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// First batch: output[0] empty (not done), output[1] = first 3 items.
	if len(outputs[0]) != 0 {
		t.Errorf("expected empty done output, got %d items", len(outputs[0]))
	}
	if len(outputs[1]) != 3 {
		t.Errorf("expected 3 items in first batch, got %d", len(outputs[1]))
	}
}

func TestExecuteSplitInBatches_AllBatches(t *testing.T) {
	wf := &manifest.Workflow{
		ID:   "test",
		Name: "test",
		Nodes: []manifest.Node{
			{ID: "1", Name: "Split", Type: "n8n-nodes-base.splitInBatches", Position: [2]float64{0, 0}, Parameters: map[string]interface{}{}},
		},
	}
	g, _ := dag.BuildGraph(wf)
	w := dag.NewWalker(g, wf)
	// Simulate Next() being called to increment execution count.
	w.Start()
	w.Next()

	params := map[string]interface{}{"batchSize": 2.0}
	inputData := []manifest.NodeExecutionData{
		{JSON: map[string]interface{}{"i": 1}},
		{JSON: map[string]interface{}{"i": 2}},
		{JSON: map[string]interface{}{"i": 3}},
	}

	// Batch 0: items [1,2]
	outputs, err := ExecuteSplitInBatches(params, inputData, w, "Split")
	if err != nil {
		t.Fatalf("batch 0 error: %v", err)
	}
	if len(outputs[1]) != 2 {
		t.Errorf("batch 0: expected 2 items, got %d", len(outputs[1]))
	}

	// Simulate loop iteration: accumulate results, re-execute.
	ls := w.GetLoopState("Split")
	ls.AccumulatedResults = append(ls.AccumulatedResults,
		manifest.NodeExecutionData{JSON: map[string]interface{}{"processed": true}},
		manifest.NodeExecutionData{JSON: map[string]interface{}{"processed": true}},
	)

	// Batch 1: items [3]
	outputs, err = ExecuteSplitInBatches(params, nil, w, "Split")
	if err != nil {
		t.Fatalf("batch 1 error: %v", err)
	}
	if len(outputs[1]) != 1 {
		t.Errorf("batch 1: expected 1 item, got %d", len(outputs[1]))
	}

	// Simulate another loop iteration.
	ls.AccumulatedResults = append(ls.AccumulatedResults,
		manifest.NodeExecutionData{JSON: map[string]interface{}{"processed": true}},
	)

	// Batch 2: done
	outputs, err = ExecuteSplitInBatches(params, nil, w, "Split")
	if err != nil {
		t.Fatalf("done error: %v", err)
	}
	if len(outputs[0]) != 3 {
		t.Errorf("done: expected 3 accumulated results, got %d", len(outputs[0]))
	}
	if len(outputs[1]) != 0 {
		t.Errorf("done: expected empty loop body output, got %d", len(outputs[1]))
	}
}

// --- StopAndError tests ---

func TestExecuteStopAndError(t *testing.T) {
	params := map[string]interface{}{
		"errorMessage": "Something went wrong",
	}

	_, err := ExecuteStopAndError(params)
	if err == nil {
		t.Fatal("expected error from StopAndError")
	}

	stopErr, ok := err.(*StopAndErrorResult)
	if !ok {
		t.Fatalf("expected StopAndErrorResult, got %T", err)
	}
	if stopErr.Message != "Something went wrong" {
		t.Errorf("expected message 'Something went wrong', got %q", stopErr.Message)
	}
}

func TestExecuteStopAndError_DefaultMessage(t *testing.T) {
	params := map[string]interface{}{}

	_, err := ExecuteStopAndError(params)
	if err == nil {
		t.Fatal("expected error from StopAndError")
	}

	stopErr := err.(*StopAndErrorResult)
	if stopErr.Message != "Workflow stopped by StopAndError node" {
		t.Errorf("unexpected default message: %q", stopErr.Message)
	}
}

// --- Dispatcher tests for new node types ---

func TestClassifyNode_NewLogicTypes(t *testing.T) {
	newLogicTypes := []string{
		"n8n-nodes-base.filter",
		"n8n-nodes-base.set",
		"n8n-nodes-base.itemLists",
		"n8n-nodes-base.compareDatasets",
		"n8n-nodes-base.splitInBatches",
		"n8n-nodes-base.stopAndError",
		"n8n-nodes-base.executeWorkflow",
	}

	for _, nodeType := range newLogicTypes {
		if got := ClassifyNode(nodeType); got != CategoryLogic {
			t.Errorf("ClassifyNode(%q) = %d, want CategoryLogic (%d)", nodeType, got, CategoryLogic)
		}
	}
}
