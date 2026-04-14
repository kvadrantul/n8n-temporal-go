package dag

import (
	"fmt"

	"github.com/n8n-temporal-go/manifest"
)

// BuildGraph converts an n8n manifest into a directed graph.
// Vertices are keyed by node name; edges carry source-output and dest-input indices.
// Supports cycles for SplitInBatches loops. Back-edges are automatically detected.
func BuildGraph(wf *manifest.Workflow) (*DiGraph, error) {
	g := NewDiGraph()

	// Add vertices.
	for _, n := range wf.Nodes {
		if err := g.AddVertex(n.Name, n.Type); err != nil {
			return nil, fmt.Errorf("dag: add vertex %q: %w", n.Name, err)
		}
	}

	// Add edges from connections.
	for srcName, conns := range wf.Connections {
		for outIdx, outputs := range conns.Main {
			for _, conn := range outputs {
				if err := g.AddEdge(srcName, conn.Node, outIdx, conn.Index); err != nil {
					return nil, fmt.Errorf("dag: add edge %q -> %q: %w", srcName, conn.Node, err)
				}
			}
		}
	}

	// Detect back-edges: edges forming loops back to SplitInBatches nodes.
	detectBackEdges(g)

	return g, nil
}

// detectBackEdges marks edges that form loops back to SplitInBatches nodes.
// A back-edge is an edge whose target is a SplitInBatches node and whose source
// is reachable from that SplitInBatches node via forward (non-back) edges.
func detectBackEdges(g *DiGraph) {
	for name, v := range g.vertices {
		if v.Type != "n8n-nodes-base.splitInBatches" {
			continue
		}

		// BFS from this SplitInBatches node to find all reachable nodes.
		reachable := bfsReachable(g, name)

		// Mark any edge from a reachable node back to this SplitInBatches as a back-edge.
		inEdges := g.InEdges(name)
		for i, e := range inEdges {
			if reachable[e.Source] {
				g.inEdges[name][i].IsBackEdge = true
				// Also mark in the outEdges list of the source.
				for j, oe := range g.outEdges[e.Source] {
					if oe.Target == name && oe.SourceOutput == e.SourceOutput && oe.DestInput == e.DestInput {
						g.outEdges[e.Source][j].IsBackEdge = true
					}
				}
			}
		}
	}
}

// bfsReachable returns all nodes reachable from start via forward (non-back) edges.
func bfsReachable(g *DiGraph, start string) map[string]bool {
	visited := map[string]bool{start: true}
	queue := []string{start}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, e := range g.OutEdges(cur) {
			if e.IsBackEdge {
				continue
			}
			if !visited[e.Target] {
				visited[e.Target] = true
				queue = append(queue, e.Target)
			}
		}
	}
	return visited
}

// FindStartNodes returns node names with zero in-degree (no incoming edges).
// Iterates wf.Nodes for deterministic ordering.
func FindStartNodes(g *DiGraph, wf *manifest.Workflow) []string {
	var starts []string
	for _, n := range wf.Nodes {
		if len(g.InEdges(n.Name)) == 0 {
			starts = append(starts, n.Name)
		}
	}
	return starts
}
