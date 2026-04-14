package manifest

import (
	"testing"
)

func TestParseWorkflow_SimpleLinear(t *testing.T) {
	data := []byte(`{
		"id": "wf-001",
		"name": "Test",
		"nodes": [
			{"id": "1", "name": "Trigger", "type": "n8n-nodes-base.manualTrigger", "typeVersion": 1, "position": [0, 0], "parameters": {}},
			{"id": "2", "name": "Step1", "type": "n8n-nodes-base.noOp", "typeVersion": 1, "position": [200, 0], "parameters": {}}
		],
		"connections": {
			"Trigger": {"main": [[{"node": "Step1", "type": "main", "index": 0}]]}
		},
		"settings": {},
		"active": false
	}`)

	wf, err := ParseWorkflow(data)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if wf.Name != "Test" {
		t.Errorf("expected name 'Test', got %q", wf.Name)
	}
	if len(wf.Nodes) != 2 {
		t.Errorf("expected 2 nodes, got %d", len(wf.Nodes))
	}
	if len(wf.Connections) != 1 {
		t.Errorf("expected 1 connection source, got %d", len(wf.Connections))
	}
}

func TestParseWorkflow_InvalidJSON(t *testing.T) {
	_, err := ParseWorkflow([]byte(`not json`))
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestParseWorkflow_NoNodes(t *testing.T) {
	data := []byte(`{"id": "1", "name": "Empty", "nodes": [], "connections": {}, "settings": {}}`)
	_, err := ParseWorkflow(data)
	if err == nil {
		t.Fatal("expected error for empty nodes")
	}
}

func TestParseWorkflow_DuplicateNodeNames(t *testing.T) {
	data := []byte(`{
		"id": "1", "name": "Dup",
		"nodes": [
			{"id": "1", "name": "Same", "type": "n8n-nodes-base.noOp", "typeVersion": 1, "position": [0,0], "parameters": {}},
			{"id": "2", "name": "Same", "type": "n8n-nodes-base.noOp", "typeVersion": 1, "position": [200,0], "parameters": {}}
		],
		"connections": {},
		"settings": {}
	}`)
	_, err := ParseWorkflow(data)
	if err == nil {
		t.Fatal("expected error for duplicate names")
	}
}

func TestParseWorkflow_ConnectionToUnknownNode(t *testing.T) {
	data := []byte(`{
		"id": "1", "name": "Bad",
		"nodes": [
			{"id": "1", "name": "Trigger", "type": "n8n-nodes-base.manualTrigger", "typeVersion": 1, "position": [0,0], "parameters": {}}
		],
		"connections": {
			"Trigger": {"main": [[{"node": "NonExistent", "type": "main", "index": 0}]]}
		},
		"settings": {}
	}`)
	_, err := ParseWorkflow(data)
	if err == nil {
		t.Fatal("expected error for unknown connection target")
	}
}

func TestParseWorkflow_EmptyNodeName(t *testing.T) {
	data := []byte(`{
		"id": "1", "name": "Bad",
		"nodes": [
			{"id": "1", "name": "", "type": "n8n-nodes-base.noOp", "typeVersion": 1, "position": [0,0], "parameters": {}}
		],
		"connections": {},
		"settings": {}
	}`)
	_, err := ParseWorkflow(data)
	if err == nil {
		t.Fatal("expected error for empty node name")
	}
}

func TestParseWorkflow_EmptyNodeType(t *testing.T) {
	data := []byte(`{
		"id": "1", "name": "Bad",
		"nodes": [
			{"id": "1", "name": "Node", "type": "", "typeVersion": 1, "position": [0,0], "parameters": {}}
		],
		"connections": {},
		"settings": {}
	}`)
	_, err := ParseWorkflow(data)
	if err == nil {
		t.Fatal("expected error for empty node type")
	}
}

func TestParseWorkflow_IfBranch(t *testing.T) {
	data := []byte(`{
		"id": "wf-if",
		"name": "If Branch",
		"nodes": [
			{"id": "1", "name": "Trigger", "type": "n8n-nodes-base.manualTrigger", "typeVersion": 1, "position": [0,0], "parameters": {}},
			{"id": "2", "name": "If", "type": "n8n-nodes-base.if", "typeVersion": 2, "position": [200,0], "parameters": {}},
			{"id": "3", "name": "True", "type": "n8n-nodes-base.noOp", "typeVersion": 1, "position": [400,0], "parameters": {}},
			{"id": "4", "name": "False", "type": "n8n-nodes-base.noOp", "typeVersion": 1, "position": [400,200], "parameters": {}}
		],
		"connections": {
			"Trigger": {"main": [[{"node": "If", "type": "main", "index": 0}]]},
			"If": {"main": [
				[{"node": "True", "type": "main", "index": 0}],
				[{"node": "False", "type": "main", "index": 0}]
			]}
		},
		"settings": {}
	}`)

	wf, err := ParseWorkflow(data)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(wf.Nodes) != 4 {
		t.Errorf("expected 4 nodes, got %d", len(wf.Nodes))
	}
	ifConns := wf.Connections["If"]
	if len(ifConns.Main) != 2 {
		t.Errorf("expected 2 output indices for If, got %d", len(ifConns.Main))
	}
}

func TestParseWorkflow_ConnectionSourceNotFound(t *testing.T) {
	data := []byte(`{
		"id": "1", "name": "Bad",
		"nodes": [
			{"id": "1", "name": "Trigger", "type": "n8n-nodes-base.manualTrigger", "typeVersion": 1, "position": [0,0], "parameters": {}}
		],
		"connections": {
			"Ghost": {"main": [[{"node": "Trigger", "type": "main", "index": 0}]]}
		},
		"settings": {}
	}`)
	_, err := ParseWorkflow(data)
	if err == nil {
		t.Fatal("expected error for unknown connection source")
	}
}
