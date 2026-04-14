package dag

import (
	"fmt"

	"github.com/dominikbraun/graph"
	"github.com/n8n-temporal-go/manifest"
)

// EdgeAttr keys stored on graph edges.
const (
	AttrSourceOutput = "source_output"
	AttrDestInput    = "dest_input"
)

// BuildGraph converts an n8n manifest into a directed acyclic graph.
// Vertices are keyed by node name; edges carry source-output and dest-input indices.
func BuildGraph(wf *manifest.Workflow) (graph.Graph[string, string], error) {
	g := graph.New(graph.StringHash, graph.Directed(), graph.PreventCycles())

	// Index nodes by name for quick lookup.
	nodeByName := make(map[string]*manifest.Node, len(wf.Nodes))
	for i := range wf.Nodes {
		nodeByName[wf.Nodes[i].Name] = &wf.Nodes[i]
	}

	// Add vertices.
	for _, n := range wf.Nodes {
		node := n // capture loop variable
		if err := g.AddVertex(node.Name, graph.VertexAttribute("type", node.Type)); err != nil {
			return nil, fmt.Errorf("dag: add vertex %q: %w", node.Name, err)
		}
	}

	// Add edges from connections.
	for srcName, conns := range wf.Connections {
		for outIdx, outputs := range conns.Main {
			for _, conn := range outputs {
				err := g.AddEdge(srcName, conn.Node,
					graph.EdgeAttribute(AttrSourceOutput, fmt.Sprintf("%d", outIdx)),
					graph.EdgeAttribute(AttrDestInput, fmt.Sprintf("%d", conn.Index)),
				)
				if err != nil {
					return nil, fmt.Errorf("dag: add edge %q -> %q: %w", srcName, conn.Node, err)
				}
			}
		}
	}

	return g, nil
}

// FindStartNodes returns node names with zero in-degree (no incoming edges).
// These are typically trigger nodes that begin the workflow.
func FindStartNodes(g graph.Graph[string, string], wf *manifest.Workflow) ([]string, error) {
	pm, err := g.PredecessorMap()
	if err != nil {
		return nil, fmt.Errorf("dag: predecessor map: %w", err)
	}

	var starts []string
	for _, n := range wf.Nodes {
		preds, ok := pm[n.Name]
		if !ok || len(preds) == 0 {
			starts = append(starts, n.Name)
		}
	}
	return starts, nil
}

// EdgeInfo describes a single edge in the graph with its routing metadata.
type EdgeInfo struct {
	Source      string
	Target      string
	SourceOutput int
	DestInput    int
}

// GetIncomingEdges returns all edges pointing to the given node.
func GetIncomingEdges(g graph.Graph[string, string], nodeName string, wf *manifest.Workflow) ([]EdgeInfo, error) {
	pm, err := g.PredecessorMap()
	if err != nil {
		return nil, err
	}

	preds, ok := pm[nodeName]
	if !ok {
		return nil, nil
	}

	var edges []EdgeInfo
	for predName := range preds {
		edge, err := g.Edge(predName, nodeName)
		if err != nil {
			return nil, fmt.Errorf("dag: get edge %q -> %q: %w", predName, nodeName, err)
		}
		srcOut := 0
		destIn := 0
		if v, ok := edge.Properties.Attributes[AttrSourceOutput]; ok {
			fmt.Sscanf(v, "%d", &srcOut)
		}
		if v, ok := edge.Properties.Attributes[AttrDestInput]; ok {
			fmt.Sscanf(v, "%d", &destIn)
		}
		edges = append(edges, EdgeInfo{
			Source:       predName,
			Target:       nodeName,
			SourceOutput: srcOut,
			DestInput:    destIn,
		})
	}
	return edges, nil
}

// GetOutgoingEdges returns all edges going from the given node.
func GetOutgoingEdges(g graph.Graph[string, string], nodeName string) ([]EdgeInfo, error) {
	am, err := g.AdjacencyMap()
	if err != nil {
		return nil, err
	}

	targets, ok := am[nodeName]
	if !ok {
		return nil, nil
	}

	var edges []EdgeInfo
	for targetName := range targets {
		edge, err := g.Edge(nodeName, targetName)
		if err != nil {
			return nil, fmt.Errorf("dag: get edge %q -> %q: %w", nodeName, targetName, err)
		}
		srcOut := 0
		destIn := 0
		if v, ok := edge.Properties.Attributes[AttrSourceOutput]; ok {
			fmt.Sscanf(v, "%d", &srcOut)
		}
		if v, ok := edge.Properties.Attributes[AttrDestInput]; ok {
			fmt.Sscanf(v, "%d", &destIn)
		}
		edges = append(edges, EdgeInfo{
			Source:       nodeName,
			Target:       targetName,
			SourceOutput: srcOut,
			DestInput:    destIn,
		})
	}
	return edges, nil
}
