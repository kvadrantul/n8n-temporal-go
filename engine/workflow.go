package engine

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/n8n-temporal-go/dag"
	"github.com/n8n-temporal-go/expr"
	"github.com/n8n-temporal-go/manifest"
	"github.com/n8n-temporal-go/registry"
)

// RunN8NWorkflow is the "Super Workflow" — a single Temporal Workflow function
// that interprets an n8n manifest by traversing its node graph and dispatching
// each node according to its type: logic, wait, child workflow, or activity.
// Uses default engine configuration.
func RunN8NWorkflow(ctx workflow.Context, wf manifest.Workflow) (*ExecutionResult, error) {
	return runWorkflow(ctx, wf, DefaultEngineConfig())
}

// NewWorkflowFunc creates a workflow function with custom engine configuration.
// The config is captured at registration time via closure (Temporal-safe).
//
// Usage:
//
//	w.RegisterWorkflowWithOptions(
//	    engine.NewWorkflowFunc(cfg),
//	    workflow.RegisterOptions{Name: "RunN8NWorkflow"},
//	)
func NewWorkflowFunc(cfg *EngineConfig) func(workflow.Context, manifest.Workflow) (*ExecutionResult, error) {
	return func(ctx workflow.Context, wf manifest.Workflow) (*ExecutionResult, error) {
		return runWorkflow(ctx, wf, cfg)
	}
}

// runWorkflow is the core interpreter loop.
func runWorkflow(ctx workflow.Context, wf manifest.Workflow, cfg *EngineConfig) (*ExecutionResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting n8n workflow", "name", wf.Name, "id", wf.ID)

	if cfg == nil {
		cfg = DefaultEngineConfig()
	}

	// 1. Build the graph from manifest connections.
	g, err := dag.BuildGraph(&wf)
	if err != nil {
		return nil, fmt.Errorf("workflow: build graph: %w", err)
	}

	// 2. Create walker and execution state.
	walker := dag.NewWalker(g, &wf)
	state := NewExecutionState()
	resolver := expr.NewResolver()

	// Index nodes by name for quick access.
	nodeByName := make(map[string]*manifest.Node, len(wf.Nodes))
	for i := range wf.Nodes {
		nodeByName[wf.Nodes[i].Name] = &wf.Nodes[i]
	}

	// 3. Seed start nodes.
	_, err = walker.Start()
	if err != nil {
		return nil, fmt.Errorf("workflow: find start nodes: %w", err)
	}

	// 4. Main interpreter loop.
	for {
		nodeName, ok := walker.Next()
		if !ok {
			break // No more nodes to process.
		}

		node, exists := nodeByName[nodeName]
		if !exists {
			return nil, fmt.Errorf("workflow: node %q not found in manifest", nodeName)
		}

		// Skip disabled nodes — pass input through.
		if node.Disabled {
			logger.Info("Skipping disabled node", "node", nodeName)
			state.SetNodeSkipped(nodeName)
			inputData := assembleInputData(walker, nodeName)
			state.SetNodeOutput(nodeName, [][]manifest.NodeExecutionData{inputData})
			walker.EnqueueSuccessors(nodeName, [][]manifest.NodeExecutionData{inputData})
			continue
		}

		logger.Info("Executing node", "node", nodeName, "type", node.Type)

		// Assemble input data from predecessor outputs.
		inputData := assembleInputData(walker, nodeName)

		// Resolve parameters (replace {{ }} expressions).
		resolvedParams, err := resolver.ResolveParams(node.Parameters, state, inputData)
		if err != nil {
			if handleErr := handleNodeError(node, state, walker, err); handleErr != nil {
				return nil, handleErr
			}
			continue
		}

		// Dispatch based on node category.
		var outputData [][]manifest.NodeExecutionData

		category := classifyNodeWithConfig(node.Type, cfg.DispatchConfig)
		switch category {
		case CategoryLogic:
			outputData, err = executeLogicNode(node, resolvedParams, inputData, walker, state)
		case CategoryWait:
			outputData, err = executeWaitNode(ctx, node, resolvedParams, inputData)
		case CategoryChildWorkflow:
			outputData, err = executeChildWorkflowNode(ctx, node, resolvedParams, inputData, cfg)
		case CategoryActivity:
			outputData, err = executeActivityNode(ctx, node, resolvedParams, inputData, cfg)
		}

		if err != nil {
			// StopAndError sentinel: stop workflow with user-defined error message.
			if stopErr, ok := err.(*StopAndErrorResult); ok {
				state.SetNodeError(nodeName, stopErr)
				return &ExecutionResult{
					Status:         "error",
					NodeOutputs:    state.NodeOutputs,
					ExecutionOrder: state.ExecutionOrder,
					Errors:         state.Errors,
				}, nil
			}
			if handleErr := handleNodeError(node, state, walker, err); handleErr != nil {
				return nil, handleErr
			}
			continue
		}

		// Store output and enqueue successors.
		state.SetNodeOutput(nodeName, outputData)
		walker.EnqueueSuccessors(nodeName, outputData)
	}

	// 5. Build and return result.
	status := "success"
	if len(state.Errors) > 0 {
		status = "error"
	}

	return &ExecutionResult{
		Status:         status,
		NodeOutputs:    state.NodeOutputs,
		ExecutionOrder: state.ExecutionOrder,
		Errors:         state.Errors,
	}, nil
}

// executeLogicNode dispatches to the appropriate pure Go logic function.
func executeLogicNode(
	node *manifest.Node,
	params map[string]interface{},
	inputData []manifest.NodeExecutionData,
	walker *dag.Walker,
	state *ExecutionState,
) ([][]manifest.NodeExecutionData, error) {
	switch node.Type {
	case "n8n-nodes-base.if":
		return ExecuteIfNode(params, inputData)

	case "n8n-nodes-base.switch":
		return ExecuteSwitchNode(params, inputData)

	case "n8n-nodes-base.merge":
		// Merge nodes collect from multiple input indices.
		inputs := assembleMergeInputs(walker, node.Name)
		return ExecuteMergeNode(params, inputs)

	case "n8n-nodes-base.noOp":
		return ExecuteNoOpNode(inputData), nil

	case "n8n-nodes-base.manualTrigger",
		"n8n-nodes-base.executeWorkflowTrigger",
		"n8n-nodes-base.start",
		"n8n-nodes-base.scheduleTrigger":
		return ExecuteTriggerNode(), nil

	case "n8n-nodes-base.filter":
		return ExecuteFilterNode(params, inputData)

	case "n8n-nodes-base.set":
		return ExecuteSetNode(params, inputData)

	case "n8n-nodes-base.itemLists":
		return ExecuteItemListsNode(params, inputData)

	case "n8n-nodes-base.compareDatasets":
		inputs := assembleMergeInputs(walker, node.Name)
		return ExecuteCompareDatasets(params, inputs)

	case "n8n-nodes-base.splitInBatches":
		return ExecuteSplitInBatches(params, inputData, walker, node.Name)

	case "n8n-nodes-base.stopAndError":
		return ExecuteStopAndError(params)

	case "n8n-nodes-base.executeWorkflow":
		// ExecuteWorkflow is handled specially — it's a logic node that
		// invokes a child workflow. This will be wired in Phase 5.
		return ExecuteNoOpNode(inputData), nil

	default:
		// Unknown logic node — treat as passthrough.
		return ExecuteNoOpNode(inputData), nil
	}
}

// executeWaitNode maps to workflow.Sleep.
func executeWaitNode(
	ctx workflow.Context,
	node *manifest.Node,
	params map[string]interface{},
	inputData []manifest.NodeExecutionData,
) ([][]manifest.NodeExecutionData, error) {
	duration := extractWaitDuration(params)

	if err := workflow.Sleep(ctx, duration); err != nil {
		return nil, fmt.Errorf("wait node %q: sleep: %w", node.Name, err)
	}

	// Pass input data through after sleep.
	return [][]manifest.NodeExecutionData{inputData}, nil
}

// executeChildWorkflowNode dispatches via workflow.ExecuteChildWorkflow.
// This integrates with the existing platform where each step is a child workflow.
func executeChildWorkflowNode(
	ctx workflow.Context,
	node *manifest.Node,
	params map[string]interface{},
	inputData []manifest.NodeExecutionData,
	cfg *EngineConfig,
) ([][]manifest.NodeExecutionData, error) {
	if cfg.DispatchConfig == nil {
		return nil, fmt.Errorf("child workflow dispatch: no dispatch config for node %q", node.Name)
	}

	cwCfg, ok := cfg.DispatchConfig.ChildWorkflowTypes[node.Type]
	if !ok {
		return nil, fmt.Errorf("child workflow dispatch: node type %q not configured", node.Type)
	}

	childOpts := workflow.ChildWorkflowOptions{
		RetryPolicy: buildRetryPolicy(node),
	}
	if cwCfg.TaskQueue != "" {
		childOpts.TaskQueue = cwCfg.TaskQueue
	}
	childCtx := workflow.WithChildOptions(ctx, childOpts)

	input := registry.ActivityInput{
		NodeType:    node.Type,
		NodeName:    node.Name,
		Parameters:  params,
		Credentials: node.Credentials,
		InputData:   inputData,
	}

	var output registry.ActivityOutput
	err := workflow.ExecuteChildWorkflow(childCtx, cwCfg.WorkflowName, input).Get(childCtx, &output)
	if err != nil {
		return nil, fmt.Errorf("child workflow %q (%s): %w", node.Name, cwCfg.WorkflowName, err)
	}

	return output.Data, nil
}

// executeActivityNode dispatches via workflow.ExecuteActivity.
func executeActivityNode(
	ctx workflow.Context,
	node *manifest.Node,
	params map[string]interface{},
	inputData []manifest.NodeExecutionData,
	cfg *EngineConfig,
) ([][]manifest.NodeExecutionData, error) {
	activityName := registry.ActivityNameFor(node.Type)

	timeout := cfg.DefaultActivityTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}

	actOpts := workflow.ActivityOptions{
		StartToCloseTimeout: timeout,
		RetryPolicy:         buildRetryPolicy(node),
	}
	actCtx := workflow.WithActivityOptions(ctx, actOpts)

	input := registry.ActivityInput{
		NodeType:    node.Type,
		NodeName:    node.Name,
		Parameters:  params,
		Credentials: node.Credentials,
		InputData:   inputData,
	}

	var output registry.ActivityOutput
	err := workflow.ExecuteActivity(actCtx, activityName, input).Get(actCtx, &output)
	if err != nil {
		return nil, fmt.Errorf("activity %q (%s): %w", node.Name, node.Type, err)
	}

	return output.Data, nil
}

// handleNodeError processes errors based on the node's OnError setting.
// Returns nil if the error was handled (continue), or the error to propagate.
func handleNodeError(
	node *manifest.Node,
	state *ExecutionState,
	walker *dag.Walker,
	err error,
) error {
	state.SetNodeError(node.Name, err)

	switch node.OnError {
	case "continueRegularOutput":
		// Swallow error, produce empty output on first output.
		emptyOutput := [][]manifest.NodeExecutionData{{}}
		state.SetNodeOutput(node.Name, emptyOutput)
		walker.EnqueueSuccessors(node.Name, emptyOutput)
		return nil

	case "continueErrorOutput":
		// Route error to the last output index.
		errorItem := manifest.NodeExecutionData{
			JSON: map[string]interface{}{
				"error":   err.Error(),
				"message": fmt.Sprintf("Node %q failed: %s", node.Name, err.Error()),
			},
		}
		emptyOutput := [][]manifest.NodeExecutionData{{}, {errorItem}}
		state.SetNodeOutput(node.Name, emptyOutput)
		walker.EnqueueSuccessors(node.Name, emptyOutput)
		return nil

	default:
		// "stopWorkflow" or no setting — propagate the error.
		if node.ContinueOnFail {
			errorItem := manifest.NodeExecutionData{
				JSON: map[string]interface{}{
					"error": err.Error(),
				},
			}
			state.SetNodeOutput(node.Name, [][]manifest.NodeExecutionData{{errorItem}})
			walker.EnqueueSuccessors(node.Name, [][]manifest.NodeExecutionData{{errorItem}})
			return nil
		}
		return fmt.Errorf("node %q (%s): %w", node.Name, node.Type, err)
	}
}

// assembleInputData collects data from all upstream nodes for a given node.
func assembleInputData(walker *dag.Walker, nodeName string) []manifest.NodeExecutionData {
	data := walker.GetWaitingInput(nodeName, 0)
	if len(data) > 0 {
		return data
	}
	return nil
}

// assembleMergeInputs collects inputs from all input indices for a merge node.
func assembleMergeInputs(walker *dag.Walker, nodeName string) map[int][]manifest.NodeExecutionData {
	inputs := make(map[int][]manifest.NodeExecutionData)
	for idx := 0; idx < 10; idx++ {
		data := walker.GetWaitingInput(nodeName, idx)
		if data == nil {
			break
		}
		inputs[idx] = data
	}
	return inputs
}

// buildRetryPolicy converts n8n retry settings to a Temporal RetryPolicy.
func buildRetryPolicy(node *manifest.Node) *temporal.RetryPolicy {
	if !node.RetryOnFail {
		return &temporal.RetryPolicy{
			MaximumAttempts: 1,
		}
	}

	maxAttempts := int32(node.MaxTries)
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	if maxAttempts > 5 {
		maxAttempts = 5
	}

	interval := time.Duration(node.WaitBetweenTries) * time.Millisecond
	if interval <= 0 {
		interval = 1 * time.Second
	}
	if interval > 5*time.Second {
		interval = 5 * time.Second
	}

	return &temporal.RetryPolicy{
		MaximumAttempts:    maxAttempts,
		InitialInterval:    interval,
		BackoffCoefficient: 1.0, // n8n uses fixed intervals.
	}
}

// extractWaitDuration parses the wait duration from node parameters.
func extractWaitDuration(params map[string]interface{}) time.Duration {
	amount := 1.0
	unit := "seconds"

	if a, ok := params["amount"].(float64); ok {
		amount = a
	}
	if u, ok := params["unit"].(string); ok {
		unit = u
	}

	switch unit {
	case "seconds":
		return time.Duration(amount) * time.Second
	case "minutes":
		return time.Duration(amount) * time.Minute
	case "hours":
		return time.Duration(amount) * time.Hour
	default:
		return time.Duration(amount) * time.Second
	}
}
