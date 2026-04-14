package engine

// NodeCategory determines how a node is executed within the workflow.
type NodeCategory int

const (
	// CategoryLogic nodes run as pure Go functions inside the workflow.
	// They are deterministic and side-effect-free.
	CategoryLogic NodeCategory = iota

	// CategoryWait nodes map to workflow.Sleep.
	CategoryWait

	// CategoryChildWorkflow nodes are dispatched via workflow.ExecuteChildWorkflow.
	// Used for integration with existing Temporal platform child workflows.
	CategoryChildWorkflow

	// CategoryActivity nodes are dispatched via workflow.ExecuteActivity.
	CategoryActivity
)

// logicNodeTypes are n8n node types that execute as pure logic within the workflow.
var logicNodeTypes = map[string]bool{
	"n8n-nodes-base.if":                       true,
	"n8n-nodes-base.switch":                   true,
	"n8n-nodes-base.merge":                    true,
	"n8n-nodes-base.noOp":                     true,
	"n8n-nodes-base.manualTrigger":            true,
	"n8n-nodes-base.executeWorkflowTrigger":   true,
	"n8n-nodes-base.start":                    true,
	"n8n-nodes-base.scheduleTrigger":          true,
	"n8n-nodes-base.filter":                   true,
	"n8n-nodes-base.set":                      true,
	"n8n-nodes-base.itemLists":                true,
	"n8n-nodes-base.compareDatasets":          true,
	"n8n-nodes-base.splitInBatches":           true,
	"n8n-nodes-base.stopAndError":             true,
	"n8n-nodes-base.executeWorkflow":          true,
}

// waitNodeTypes are n8n node types that map to workflow.Sleep.
var waitNodeTypes = map[string]bool{
	"n8n-nodes-base.wait": true,
}

// ClassifyNode returns the execution category for an n8n node type.
// Priority: Logic -> Wait -> ChildWorkflow (if configured) -> Activity (fallback).
func ClassifyNode(nodeType string) NodeCategory {
	return classifyNodeWithConfig(nodeType, nil)
}

// classifyNodeWithConfig classifies a node with optional dispatch config.
func classifyNodeWithConfig(nodeType string, dc *DispatchConfig) NodeCategory {
	if logicNodeTypes[nodeType] {
		return CategoryLogic
	}
	if waitNodeTypes[nodeType] {
		return CategoryWait
	}
	if dc != nil && dc.ChildWorkflowTypes != nil {
		if _, ok := dc.ChildWorkflowTypes[nodeType]; ok {
			return CategoryChildWorkflow
		}
	}
	return CategoryActivity
}

// IsTriggerNode returns true if the node type is a trigger/start node.
func IsTriggerNode(nodeType string) bool {
	switch nodeType {
	case "n8n-nodes-base.manualTrigger",
		"n8n-nodes-base.executeWorkflowTrigger",
		"n8n-nodes-base.start",
		"n8n-nodes-base.scheduleTrigger":
		return true
	}
	return false
}
