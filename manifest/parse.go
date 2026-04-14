package manifest

import (
	"encoding/json"
	"fmt"
)

// ParseWorkflow deserializes raw JSON into a Workflow and validates it.
func ParseWorkflow(data []byte) (*Workflow, error) {
	var wf Workflow
	if err := json.Unmarshal(data, &wf); err != nil {
		return nil, fmt.Errorf("manifest: failed to parse JSON: %w", err)
	}
	if err := validate(&wf); err != nil {
		return nil, err
	}
	return &wf, nil
}

func validate(wf *Workflow) error {
	if len(wf.Nodes) == 0 {
		return fmt.Errorf("manifest: workflow has no nodes")
	}

	// Build a set of node names and check for duplicates.
	nodeNames := make(map[string]struct{}, len(wf.Nodes))
	for _, n := range wf.Nodes {
		if n.Name == "" {
			return fmt.Errorf("manifest: node with id %q has empty name", n.ID)
		}
		if n.Type == "" {
			return fmt.Errorf("manifest: node %q has empty type", n.Name)
		}
		if _, dup := nodeNames[n.Name]; dup {
			return fmt.Errorf("manifest: duplicate node name %q", n.Name)
		}
		nodeNames[n.Name] = struct{}{}
	}

	// Validate that all connection targets reference existing nodes.
	for srcName, conns := range wf.Connections {
		if _, ok := nodeNames[srcName]; !ok {
			return fmt.Errorf("manifest: connection source %q not found in nodes", srcName)
		}
		for outIdx, outputs := range conns.Main {
			for _, conn := range outputs {
				if _, ok := nodeNames[conn.Node]; !ok {
					return fmt.Errorf("manifest: connection from %q output[%d] references unknown node %q",
						srcName, outIdx, conn.Node)
				}
			}
		}
	}

	return nil
}
