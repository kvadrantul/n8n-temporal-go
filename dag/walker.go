package dag

import (
	"sort"

	"github.com/n8n-temporal-go/manifest"
)

// LoopControllerState tracks the state of a SplitInBatches loop.
type LoopControllerState struct {
	AllItems           []manifest.NodeExecutionData
	BatchSize          int
	CurrentBatch       int
	TotalBatches       int
	AccumulatedResults []manifest.NodeExecutionData
}

// Walker performs a data-driven BFS traversal of the workflow graph.
// Unlike a static topological sort, it only enqueues nodes whose inputs
// have actually received data — naturally skipping dead branches.
// Supports loops via SplitInBatches back-edge detection and re-execution.
type Walker struct {
	graph      *DiGraph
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

	// executionCount tracks how many times each node has been executed (for loops).
	executionCount map[string]int

	// loopState tracks SplitInBatches loop controller state.
	loopState map[string]*LoopControllerState

	// loopBodyNodes maps SplitInBatches node name -> set of nodes in its loop body.
	loopBodyNodes map[string]map[string]bool

	// maxIterations is a safety guard for loops (default 1000).
	maxIterations int
}

// NewWalker creates a walker for the given graph and workflow.
func NewWalker(g *DiGraph, wf *manifest.Workflow) *Walker {
	return NewWalkerWithMaxIterations(g, wf, 1000)
}

// NewWalkerWithMaxIterations creates a walker with a custom iteration limit.
func NewWalkerWithMaxIterations(g *DiGraph, wf *manifest.Workflow, maxIterations int) *Walker {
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

	w := &Walker{
		graph:          g,
		workflow:        wf,
		nodeByName:     nodeByName,
		waitingInputs:  make(map[string]map[int][]manifest.NodeExecutionData),
		expectedInputs: expectedInputs,
		processed:      make(map[string]bool),
		enqueued:       make(map[string]bool),
		skipped:        make(map[string]bool),
		executionCount: make(map[string]int),
		loopState:      make(map[string]*LoopControllerState),
		loopBodyNodes:  make(map[string]map[string]bool),
		maxIterations:  maxIterations,
	}

	// Pre-compute loop body nodes for each SplitInBatches.
	w.computeLoopBodies()

	return w
}

// computeLoopBodies identifies loop body nodes for each SplitInBatches node.
// Loop body = all nodes reachable from SplitInBatches output[1] via forward edges,
// stopping before re-entering the SplitInBatches itself.
func (w *Walker) computeLoopBodies() {
	for name, v := range w.graph.vertices {
		if v.Type != "n8n-nodes-base.splitInBatches" {
			continue
		}

		bodyNodes := make(map[string]bool)
		// BFS from output[1] edges of SplitInBatches.
		var queue []string
		for _, e := range w.graph.OutEdges(name) {
			if e.SourceOutput == 1 && !e.IsBackEdge {
				if !bodyNodes[e.Target] {
					bodyNodes[e.Target] = true
					queue = append(queue, e.Target)
				}
			}
		}
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			for _, e := range w.graph.OutEdges(cur) {
				if e.IsBackEdge {
					continue
				}
				if e.Target == name {
					continue // Don't include the SplitInBatches itself in its body.
				}
				if !bodyNodes[e.Target] {
					bodyNodes[e.Target] = true
					queue = append(queue, e.Target)
				}
			}
		}
		w.loopBodyNodes[name] = bodyNodes
	}
}

// Start returns the initial set of start nodes (zero in-degree).
func (w *Walker) Start() ([]string, error) {
	starts := FindStartNodes(w.graph, w.workflow)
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
	w.executionCount[name]++
	return name, true
}

// EnqueueSuccessors examines the output data from a completed node and enqueues
// downstream nodes whose input slots received data. For merge nodes, it waits
// until all expected inputs have arrived.
// Back-edges are handled specially for loop iteration.
func (w *Walker) EnqueueSuccessors(nodeName string, outputData [][]manifest.NodeExecutionData) {
	outEdges := w.graph.OutEdges(nodeName)

	// Group edges by output index, separating forward and back edges.
	forwardByOutput := make(map[int][]Edge)
	var backEdges []Edge

	for _, e := range outEdges {
		if e.IsBackEdge {
			backEdges = append(backEdges, e)
		} else {
			forwardByOutput[e.SourceOutput] = append(forwardByOutput[e.SourceOutput], e)
		}
	}

	// Process forward edges normally.
	for outIdx, items := range outputData {
		if len(items) == 0 {
			for _, e := range forwardByOutput[outIdx] {
				w.markBranchSkipped(e.Target)
			}
			continue
		}
		for _, e := range forwardByOutput[outIdx] {
			w.feedInput(e.Target, e.DestInput, items)
		}
	}

	// Process back-edges: accumulate results and re-enqueue loop controller.
	for _, e := range backEdges {
		outIdx := e.SourceOutput
		if outIdx < len(outputData) && len(outputData[outIdx]) > 0 {
			w.handleBackEdge(e, outputData[outIdx])
		}
	}
}

// handleBackEdge processes a back-edge by accumulating results and re-enqueuing
// the SplitInBatches controller for the next iteration.
func (w *Walker) handleBackEdge(e Edge, data []manifest.NodeExecutionData) {
	controllerName := e.Target

	ls, ok := w.loopState[controllerName]
	if !ok {
		return // No loop state — shouldn't happen if graph is well-formed.
	}

	// Accumulate results from this iteration.
	ls.AccumulatedResults = append(ls.AccumulatedResults, data...)

	// Reset loop body nodes for re-execution.
	w.resetLoopBody(controllerName)

	// Re-enqueue the controller with the accumulated data on its input.
	w.feedLoopController(controllerName, e.DestInput, data)
}

// resetLoopBody clears processed/enqueued/waiting state for all loop body nodes,
// allowing them to be re-executed in the next iteration.
func (w *Walker) resetLoopBody(controllerName string) {
	bodyNodes := w.loopBodyNodes[controllerName]
	for nodeName := range bodyNodes {
		delete(w.processed, nodeName)
		delete(w.enqueued, nodeName)
		delete(w.waitingInputs, nodeName)
		delete(w.skipped, nodeName)
	}
}

// feedLoopController feeds data to a loop controller and re-enqueues it.
func (w *Walker) feedLoopController(controllerName string, inputIndex int, data []manifest.NodeExecutionData) {
	// Clear controller state for re-execution.
	delete(w.processed, controllerName)
	delete(w.enqueued, controllerName)

	if _, ok := w.waitingInputs[controllerName]; !ok {
		w.waitingInputs[controllerName] = make(map[int][]manifest.NodeExecutionData)
	}
	w.waitingInputs[controllerName][inputIndex] = data

	w.enqueue(controllerName)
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

// GetLoopState returns the loop controller state for a SplitInBatches node.
func (w *Walker) GetLoopState(nodeName string) *LoopControllerState {
	return w.loopState[nodeName]
}

// SetLoopState sets the loop controller state for a SplitInBatches node.
func (w *Walker) SetLoopState(nodeName string, ls *LoopControllerState) {
	w.loopState[nodeName] = ls
}

// GetExecutionCount returns how many times a node has been executed.
func (w *Walker) GetExecutionCount(nodeName string) int {
	return w.executionCount[nodeName]
}

// MaxIterations returns the configured maximum loop iterations.
func (w *Walker) MaxIterations() int {
	return w.maxIterations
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
	inEdges := w.graph.InEdges(nodeName)

	for idx := 0; idx < expected; idx++ {
		if data, ok := inputs[idx]; ok && len(data) > 0 {
			continue // This input is filled.
		}
		// Check if all sources for this input index are processed or skipped.
		allSourcesDone := true
		hasSource := false
		for _, e := range inEdges {
			if e.IsBackEdge {
				continue // Ignore back-edges for merge readiness.
			}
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

	// Sort by node position (top-left first) for deterministic execution order.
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
