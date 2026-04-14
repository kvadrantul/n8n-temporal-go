package dag

import (
	"sort"

	"github.com/dominikbraun/graph"
	"github.com/n8n-temporal-go/manifest"
)

// Walker performs a data-driven BFS traversal of the workflow graph.
// Unlike a static topological sort, it only enqueues nodes whose inputs
// have actually received data — naturally skipping dead branches.
type Walker struct {
	graph      graph.Graph[string, string]
	workflow   *manifest.Workflow
	nodeByName map[string]*manifest.Node

	// readyQueue holds node names ready for execution, sorted by position (top-left first).
	readyQueue []string

	// waitingInputs tracks partial input data for nodes with multiple incoming edges.
	// waitingInputs[nodeName][inputIndex] = collected data items.
	waitingInputs map[string]map[int][]manifest.NodeExecutionData

	// expectedInputs tracks how many distinct input indices each node expects.
	expectedInputs map[string]int

	// processed tracks nodes that have already been executed.
	processed map[string]bool

	// enqueued prevents duplicate enqueue.
	enqueued map[string]bool

	// skipped tracks nodes known to be on dead branches.
	skipped map[string]bool
}

// NewWalker creates a walker for the given graph and workflow.
func NewWalker(g graph.Graph[string, string], wf *manifest.Workflow) *Walker {
	nodeByName := make(map[string]*manifest.Node, len(wf.Nodes))
	for i := range wf.Nodes {
		nodeByName[wf.Nodes[i].Name] = &wf.Nodes[i]
	}

	// Pre-compute expected input count per node.
	expectedInputs := make(map[string]int)
	for _, conns := range wf.Connections {
		for _, outputs := range conns.Main {
			for _, conn := range outputs {
				if conn.Index+1 > expectedInputs[conn.Node] {
					expectedInputs[conn.Node] = conn.Index + 1
				}
			}
		}
	}

	return &Walker{
		graph:          g,
		workflow:        wf,
		nodeByName:     nodeByName,
		waitingInputs:  make(map[string]map[int][]manifest.NodeExecutionData),
		expectedInputs: expectedInputs,
		processed:      make(map[string]bool),
		enqueued:       make(map[string]bool),
		skipped:        make(map[string]bool),
	}
}

// Start returns the initial set of start nodes (zero in-degree).
func (w *Walker) Start() ([]string, error) {
	starts, err := FindStartNodes(w.graph, w.workflow)
	if err != nil {
		return nil, err
	}
	for _, name := range starts {
		w.enqueue(name)
	}
	return starts, nil
}

// Next pops the next ready node from the queue. Returns ("", false) when done.
func (w *Walker) Next() (string, bool) {
	if len(w.readyQueue) == 0 {
		return "", false
	}
	name := w.readyQueue[0]
	w.readyQueue = w.readyQueue[1:]
	w.processed[name] = true
	return name, true
}

// EnqueueSuccessors examines the output data from a completed node and enqueues
// downstream nodes whose input slots received data. For merge nodes, it waits
// until all expected inputs have arrived.
func (w *Walker) EnqueueSuccessors(nodeName string, outputData [][]manifest.NodeExecutionData) {
	outEdges, err := GetOutgoingEdges(w.graph, nodeName)
	if err != nil {
		return
	}

	// Group edges by output index.
	edgesByOutput := make(map[int][]EdgeInfo)
	for _, e := range outEdges {
		edgesByOutput[e.SourceOutput] = append(edgesByOutput[e.SourceOutput], e)
	}

	// For each output index with data, feed data to connected successors.
	for outIdx, items := range outputData {
		if len(items) == 0 {
			// No data on this output — skip the branch.
			// Mark directly connected successors as potentially skippable.
			for _, e := range edgesByOutput[outIdx] {
				w.markBranchSkipped(e.Target)
			}
			continue
		}
		for _, e := range edgesByOutput[outIdx] {
			w.feedInput(e.Target, e.DestInput, items)
		}
	}
}

// GetWaitingInput returns the collected input data for a node at a given input index.
func (w *Walker) GetWaitingInput(nodeName string, inputIndex int) []manifest.NodeExecutionData {
	if inputs, ok := w.waitingInputs[nodeName]; ok {
		return inputs[inputIndex]
	}
	return nil
}

// IsProcessed returns true if the node has been executed.
func (w *Walker) IsProcessed(nodeName string) bool {
	return w.processed[nodeName]
}

func (w *Walker) feedInput(nodeName string, inputIndex int, data []manifest.NodeExecutionData) {
	if w.processed[nodeName] {
		return
	}

	if _, ok := w.waitingInputs[nodeName]; !ok {
		w.waitingInputs[nodeName] = make(map[int][]manifest.NodeExecutionData)
	}
	w.waitingInputs[nodeName][inputIndex] = append(w.waitingInputs[nodeName][inputIndex], data...)

	// Remove from skipped if it was previously marked.
	delete(w.skipped, nodeName)

	if w.isReady(nodeName) {
		w.enqueue(nodeName)
	}
}

func (w *Walker) isReady(nodeName string) bool {
	expected := w.expectedInputs[nodeName]
	if expected <= 1 {
		// Non-merge node: ready as soon as it has any input.
		return true
	}

	// Merge node: check if all expected input slots have data.
	inputs := w.waitingInputs[nodeName]
	filledCount := 0
	for idx := 0; idx < expected; idx++ {
		if data, ok := inputs[idx]; ok && len(data) > 0 {
			filledCount++
		}
	}

	// Ready when all inputs are filled OR when remaining inputs are from skipped branches.
	if filledCount == expected {
		return true
	}

	// Check if unfilled inputs are from skipped branches.
	return w.allUnfilledInputsSkipped(nodeName, inputs, expected)
}

func (w *Walker) allUnfilledInputsSkipped(nodeName string, inputs map[int][]manifest.NodeExecutionData, expected int) bool {
	inEdges, err := GetIncomingEdges(w.graph, nodeName, w.workflow)
	if err != nil {
		return false
	}

	for idx := 0; idx < expected; idx++ {
		if data, ok := inputs[idx]; ok && len(data) > 0 {
			continue // This input is filled.
		}
		// Check if all sources for this input index are processed or skipped.
		allSourcesDone := true
		hasSource := false
		for _, e := range inEdges {
			if e.DestInput == idx {
				hasSource = true
				if !w.processed[e.Source] && !w.skipped[e.Source] {
					allSourcesDone = false
					break
				}
			}
		}
		if !hasSource || !allSourcesDone {
			return false
		}
	}
	return true
}

func (w *Walker) markBranchSkipped(nodeName string) {
	if w.processed[nodeName] || w.enqueued[nodeName] {
		return
	}
	// Only skip if the node has no other pending inputs.
	if _, ok := w.waitingInputs[nodeName]; ok {
		if inputs := w.waitingInputs[nodeName]; len(inputs) > 0 {
			return // Has data from another branch, don't skip.
		}
	}
	w.skipped[nodeName] = true
}

func (w *Walker) enqueue(name string) {
	if w.enqueued[name] || w.processed[name] {
		return
	}
	w.enqueued[name] = true
	w.readyQueue = append(w.readyQueue, name)

	// Sort by node position (top-left first) for deterministic v1 execution order.
	sort.Slice(w.readyQueue, func(i, j int) bool {
		ni := w.nodeByName[w.readyQueue[i]]
		nj := w.nodeByName[w.readyQueue[j]]
		if ni == nil || nj == nil {
			return w.readyQueue[i] < w.readyQueue[j]
		}
		if ni.Position[1] != nj.Position[1] {
			return ni.Position[1] < nj.Position[1] // top first
		}
		return ni.Position[0] < nj.Position[0] // left first
	})
}
