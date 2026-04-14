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

	if order := g.Order(); order != 3 {
		t.Errorf("expected 3 vertices, got %d", order)
	}

	if size := g.Size(); size != 2 {
		t.Errorf("expected 2 edges, got %d", size)
	}
}

func TestBuildGraph_IfBranch(t *testing.T) {
	wf := makeIfWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if order := g.Order(); order != 4 {
		t.Errorf("expected 4 vertices, got %d", order)
	}

	if size := g.Size(); size != 3 {
		t.Errorf("expected 3 edges, got %d", size)
	}
}

func TestFindStartNodes_Linear(t *testing.T) {
	wf := makeLinearWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	starts := FindStartNodes(g, wf)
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

	edges := g.InEdges("True")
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

	edges := g.OutEdges("If")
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

// makeSplitInBatchesWorkflow creates a workflow with a loop:
// Trigger -> SplitInBatches -> LoopBody -> (back to SplitInBatches)
//
//	SplitInBatches output[0] -> Done (when all batches processed)
func makeSplitInBatchesWorkflow() *manifest.Workflow {
	return &manifest.Workflow{
		ID:   "wf-loop",
		Name: "SplitInBatches Loop",
		Nodes: []manifest.Node{
			{ID: "1", Name: "Trigger", Type: "n8n-nodes-base.manualTrigger", Position: [2]float64{0, 0}, Parameters: map[string]interface{}{}},
			{ID: "2", Name: "SplitInBatches", Type: "n8n-nodes-base.splitInBatches", Position: [2]float64{200, 0}, Parameters: map[string]interface{}{}},
			{ID: "3", Name: "LoopBody", Type: "n8n-nodes-base.noOp", Position: [2]float64{400, 100}, Parameters: map[string]interface{}{}},
			{ID: "4", Name: "Done", Type: "n8n-nodes-base.noOp", Position: [2]float64{400, -100}, Parameters: map[string]interface{}{}},
		},
		Connections: map[string]manifest.NodeConnections{
			"Trigger": {Main: [][]manifest.Connection{
				{{Node: "SplitInBatches", Type: "main", Index: 0}},
			}},
			"SplitInBatches": {Main: [][]manifest.Connection{
				{{Node: "Done", Type: "main", Index: 0}},       // output 0 = done
				{{Node: "LoopBody", Type: "main", Index: 0}},   // output 1 = loop body
			}},
			"LoopBody": {Main: [][]manifest.Connection{
				{{Node: "SplitInBatches", Type: "main", Index: 0}}, // back-edge
			}},
		},
	}
}

func TestBuildGraph_BackEdgeDetection(t *testing.T) {
	wf := makeSplitInBatchesWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	if g.Order() != 4 {
		t.Errorf("expected 4 vertices, got %d", g.Order())
	}
	if g.Size() != 4 {
		t.Errorf("expected 4 edges, got %d", g.Size())
	}

	// The edge from LoopBody -> SplitInBatches should be a back-edge.
	outEdges := g.OutEdges("LoopBody")
	if len(outEdges) != 1 {
		t.Fatalf("expected 1 outgoing edge from LoopBody, got %d", len(outEdges))
	}
	if !outEdges[0].IsBackEdge {
		t.Error("expected LoopBody -> SplitInBatches to be a back-edge")
	}

	// The edge from Trigger -> SplitInBatches should NOT be a back-edge.
	triggerEdges := g.OutEdges("Trigger")
	for _, e := range triggerEdges {
		if e.IsBackEdge {
			t.Errorf("Trigger -> %s should not be a back-edge", e.Target)
		}
	}

	// Edges from SplitInBatches should NOT be back-edges.
	splitEdges := g.OutEdges("SplitInBatches")
	for _, e := range splitEdges {
		if e.IsBackEdge {
			t.Errorf("SplitInBatches -> %s should not be a back-edge", e.Target)
		}
	}
}

func TestWalker_LoopBodyDetection(t *testing.T) {
	wf := makeSplitInBatchesWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	w := NewWalker(g, wf)

	// Verify loop body was detected.
	bodyNodes, ok := w.loopBodyNodes["SplitInBatches"]
	if !ok {
		t.Fatal("expected loop body nodes for SplitInBatches")
	}
	if !bodyNodes["LoopBody"] {
		t.Error("expected LoopBody to be in the loop body")
	}
	if bodyNodes["Done"] {
		t.Error("Done should NOT be in the loop body")
	}
	if bodyNodes["Trigger"] {
		t.Error("Trigger should NOT be in the loop body")
	}
}

func TestWalker_LoopReExecution(t *testing.T) {
	wf := makeSplitInBatchesWorkflow()
	g, err := BuildGraph(wf)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}

	w := NewWalker(g, wf)
	w.Start()

	// 1. Execute Trigger.
	name, ok := w.Next()
	if !ok || name != "Trigger" {
		t.Fatalf("expected Trigger, got %q", name)
	}
	w.EnqueueSuccessors("Trigger", [][]manifest.NodeExecutionData{
		{{JSON: map[string]interface{}{}}},
	})

	// 2. Execute SplitInBatches (first time).
	name, ok = w.Next()
	if !ok || name != "SplitInBatches" {
		t.Fatalf("expected SplitInBatches, got %q", name)
	}
	if w.GetExecutionCount("SplitInBatches") != 1 {
		t.Errorf("expected exec count 1, got %d", w.GetExecutionCount("SplitInBatches"))
	}

	// Set up loop state (simulating 3 items, batch size 1 = 3 iterations).
	w.SetLoopState("SplitInBatches", &LoopControllerState{
		AllItems:     []manifest.NodeExecutionData{{JSON: map[string]interface{}{"i": 1}}, {JSON: map[string]interface{}{"i": 2}}, {JSON: map[string]interface{}{"i": 3}}},
		BatchSize:    1,
		CurrentBatch: 0,
		TotalBatches: 3,
	})

	// SplitInBatches output: empty on [0] (not done yet), data on [1] (loop body).
	w.EnqueueSuccessors("SplitInBatches", [][]manifest.NodeExecutionData{
		{},                                                     // output 0 = done (empty)
		{{JSON: map[string]interface{}{"batch": 0, "i": 1}}},  // output 1 = loop body
	})

	// 3. Execute LoopBody (iteration 1).
	name, ok = w.Next()
	if !ok || name != "LoopBody" {
		t.Fatalf("expected LoopBody, got %q ok=%v", name, ok)
	}

	// LoopBody output goes via back-edge to SplitInBatches.
	w.EnqueueSuccessors("LoopBody", [][]manifest.NodeExecutionData{
		{{JSON: map[string]interface{}{"processed": 1}}},
	})

	// 4. SplitInBatches should be re-enqueued.
	name, ok = w.Next()
	if !ok || name != "SplitInBatches" {
		t.Fatalf("expected SplitInBatches (re-enqueued), got %q ok=%v", name, ok)
	}
	if w.GetExecutionCount("SplitInBatches") != 2 {
		t.Errorf("expected exec count 2, got %d", w.GetExecutionCount("SplitInBatches"))
	}

	// Verify accumulated results in loop state.
	ls := w.GetLoopState("SplitInBatches")
	if len(ls.AccumulatedResults) != 1 {
		t.Errorf("expected 1 accumulated result, got %d", len(ls.AccumulatedResults))
	}
}
