package dag

import "fmt"

// DiGraph is a directed graph that supports cycles.
// Unlike dominikbraun/graph with PreventCycles(), this allows back-edges
// needed for loop constructs like SplitInBatches.
type DiGraph struct {
	vertices map[string]*VertexData
	outEdges map[string][]Edge
	inEdges  map[string][]Edge
}

// VertexData stores metadata for a graph vertex.
type VertexData struct {
	Name string
	Type string // n8n node type
}

// Edge represents a directed edge between two vertices.
type Edge struct {
	Source       string
	Target       string
	SourceOutput int
	DestInput    int
	IsBackEdge   bool // marks back-edges for loop detection (Phase 3)
}

// NewDiGraph creates an empty directed graph.
func NewDiGraph() *DiGraph {
	return &DiGraph{
		vertices: make(map[string]*VertexData),
		outEdges: make(map[string][]Edge),
		inEdges:  make(map[string][]Edge),
	}
}

// AddVertex adds a named vertex with its node type. Returns an error if the vertex already exists.
func (g *DiGraph) AddVertex(name, nodeType string) error {
	if _, exists := g.vertices[name]; exists {
		return fmt.Errorf("vertex %q already exists", name)
	}
	g.vertices[name] = &VertexData{Name: name, Type: nodeType}
	return nil
}

// AddEdge adds a directed edge from source to target with output/input indices.
func (g *DiGraph) AddEdge(source, target string, sourceOutput, destInput int) error {
	if _, ok := g.vertices[source]; !ok {
		return fmt.Errorf("source vertex %q not found", source)
	}
	if _, ok := g.vertices[target]; !ok {
		return fmt.Errorf("target vertex %q not found", target)
	}
	e := Edge{
		Source:       source,
		Target:       target,
		SourceOutput: sourceOutput,
		DestInput:    destInput,
	}
	g.outEdges[source] = append(g.outEdges[source], e)
	g.inEdges[target] = append(g.inEdges[target], e)
	return nil
}

// Order returns the number of vertices.
func (g *DiGraph) Order() int {
	return len(g.vertices)
}

// Size returns the number of edges.
func (g *DiGraph) Size() int {
	count := 0
	for _, edges := range g.outEdges {
		count += len(edges)
	}
	return count
}

// OutEdges returns all edges going from the given vertex.
func (g *DiGraph) OutEdges(name string) []Edge {
	return g.outEdges[name]
}

// InEdges returns all edges pointing to the given vertex.
func (g *DiGraph) InEdges(name string) []Edge {
	return g.inEdges[name]
}

// HasVertex returns true if the graph contains a vertex with the given name.
func (g *DiGraph) HasVertex(name string) bool {
	_, ok := g.vertices[name]
	return ok
}

// Vertex returns vertex data by name.
func (g *DiGraph) Vertex(name string) (*VertexData, bool) {
	v, ok := g.vertices[name]
	return v, ok
}
