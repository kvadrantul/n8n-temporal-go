package dag

import (
	"testing"

	"github.com/n8n-temporal-go/manifest"
)

func makeLinearWorkflow() *manifest.Workflow {
	return &manifest.Workflow{
		ID:   "wf-1",
		Name: "Linear",
		Nodes: []manifest.Node{
			{ID: "1", Name: "Trigger", Type: "n8n-nodes-base.manualTrigger", Position: [2]float64{0, 0}, Parameters: map[string]interface{}{}},
			{ID: "2", Name: "Step1", Type: "n8n-nodes-base.noOp", Position: [2]float64{200, 0}, Parameters: map[string]interface{}{}},
			{ID: "3", Name: "Step2", Type: "n8n-nodes-base.noOp", Position: [2]float64{400, 0}, Parameters: map[string]interface{}{}},
		},
		Connections: map[string]manifest.NodeConnections{
			"Trigger": {Main: [][]manifest.Connection{
				{{Node: "Step1", Type: "main", Index: 0}},
			}},
			"Step1": {Main: [][]manifest.Connection{
				{{Node: "Step2", Type: "main", Index: 0}},
			}},
		},
	}
}

func makeIfWorkflow() *manifest.Workflow {
	return &manifest.Workflow{
		ID:   "wf-2",
		Name: "If Branch",
		Nodes: []manifest.Node{
			{ID: "1", Name: "Trigger", Type: "n8n-nodes-base.manualTrigger", Position: [2]float64{0, 0}, Parameters: map[string]interface{}{}},
			{ID: "2", Name: "If", Type: "n8n-nodes-base.if", Position: [2]float64{200, 0}, Parameters: map[string]interface{}{}},
			{ID: "3", Name: "True", Type: "n8n-nodes-base.noOp", Position: [2]float64{400, 0}, Parameters: map[string]interface{}{}},
			{ID: "4", Name: "False", Type: "n8n-nodes-base.noOp", Position: [2]float64{400, 200}, Parameters: map[string]interface{}{}},
		},
		Connections: map[string]manifest.NodeConnections{
			"Trigger": {Main: [][]manifest.Connection{
				{{Node: "If", Type: "main", Index: 0}},
			}},
			"If": {Main: [][]manifest.Connection{
				{{Node: "True", Type: "main", Index: 0}},
				{{Node: "False", Type: "main", Index: 0}},
			}},
		},
	}
}

func TestBuildGraph_Linear(t *testing.T) {
	wf := makeLinearWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	order, err := g.Order()
	if err != nil {
		t.Fatalf("graph order: %v", err)
	}
	if order != 3 {
		t.Errorf("expected 3 vertices, got %d", order)
	}

	size, err := g.Size()
	if err != nil {
		t.Fatalf("graph size: %v", err)
	}
	if size != 2 {
		t.Errorf("expected 2 edges, got %d", size)
	}
}

func TestBuildGraph_IfBranch(t *testing.T) {
	wf := makeIfWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	order, err := g.Order()
	if err != nil {
		t.Fatalf("graph order: %v", err)
	}
	if order != 4 {
		t.Errorf("expected 4 vertices, got %d", order)
	}

	size, err := g.Size()
	if err != nil {
		t.Fatalf("graph size: %v", err)
	}
	if size != 3 {
		t.Errorf("expected 3 edges, got %d", size)
	}
}

func TestFindStartNodes_Linear(t *testing.T) {
	wf := makeLinearWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	starts, err := FindStartNodes(g, wf)
	if err != nil {
		t.Fatalf("find starts: %v", err)
	}
	if len(starts) != 1 {
		t.Fatalf("expected 1 start, got %d", len(starts))
	}
	if starts[0] != "Trigger" {
		t.Errorf("expected start node 'Trigger', got %q", starts[0])
	}
}

func TestGetIncomingEdges(t *testing.T) {
	wf := makeIfWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	edges, err := GetIncomingEdges(g, "True", wf)
	if err != nil {
		t.Fatalf("get incoming: %v", err)
	}
	if len(edges) != 1 {
		t.Fatalf("expected 1 incoming edge to True, got %d", len(edges))
	}
	if edges[0].Source != "If" {
		t.Errorf("expected source 'If', got %q", edges[0].Source)
	}
	if edges[0].SourceOutput != 0 {
		t.Errorf("expected source output 0, got %d", edges[0].SourceOutput)
	}
}

func TestGetOutgoingEdges(t *testing.T) {
	wf := makeIfWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	edges, err := GetOutgoingEdges(g, "If")
	if err != nil {
		t.Fatalf("get outgoing: %v", err)
	}
	if len(edges) != 2 {
		t.Fatalf("expected 2 outgoing edges from If, got %d", len(edges))
	}
}

func TestWalker_LinearTraversal(t *testing.T) {
	wf := makeLinearWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	w := NewWalker(g, wf)
	_, err = w.Start()
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	// First node should be Trigger.
	name, ok := w.Next()
	if !ok {
		t.Fatal("expected a node")
	}
	if name != "Trigger" {
		t.Errorf("expected 'Trigger', got %q", name)
	}

	// Enqueue successors with data.
	triggerOutput := [][]manifest.NodeExecutionData{
		{{JSON: map[string]interface{}{}}},
	}
	w.EnqueueSuccessors("Trigger", triggerOutput)

	// Next should be Step1.
	name, ok = w.Next()
	if !ok {
		t.Fatal("expected Step1")
	}
	if name != "Step1" {
		t.Errorf("expected 'Step1', got %q", name)
	}

	// Enqueue successors.
	w.EnqueueSuccessors("Step1", triggerOutput)

	// Next should be Step2.
	name, ok = w.Next()
	if !ok {
		t.Fatal("expected Step2")
	}
	if name != "Step2" {
		t.Errorf("expected 'Step2', got %q", name)
	}

	// No more nodes.
	_, ok = w.Next()
	if ok {
		t.Error("expected no more nodes")
	}
}

func TestWalker_IfBranching_TrueOnly(t *testing.T) {
	wf := makeIfWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	w := NewWalker(g, wf)
	w.Start()

	// Trigger
	name, _ := w.Next()
	if name != "Trigger" {
		t.Fatalf("expected Trigger, got %q", name)
	}
	w.EnqueueSuccessors("Trigger", [][]manifest.NodeExecutionData{
		{{JSON: map[string]interface{}{}}},
	})

	// If
	name, _ = w.Next()
	if name != "If" {
		t.Fatalf("expected If, got %q", name)
	}

	// If produces data only on output[0] (true), empty on output[1] (false).
	w.EnqueueSuccessors("If", [][]manifest.NodeExecutionData{
		{{JSON: map[string]interface{}{"result": true}}}, // output 0 - true
		{}, // output 1 - false (empty)
	})

	// Only True branch should be enqueued.
	name, ok := w.Next()
	if !ok {
		t.Fatal("expected True branch node")
	}
	if name != "True" {
		t.Errorf("expected 'True', got %q", name)
	}

	// False branch should NOT be enqueued.
	_, ok = w.Next()
	if ok {
		t.Error("expected no more nodes (False branch should be skipped)")
	}
}
