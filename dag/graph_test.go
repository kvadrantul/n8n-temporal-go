package dag

import (
	"testing"
)

func TestDiGraph_AddVertex(t *testing.T) {
	g := NewDiGraph()
	if err := g.AddVertex("A", "typeA"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !g.HasVertex("A") {
		t.Error("expected vertex A to exist")
	}
	if g.Order() != 1 {
		t.Errorf("expected order 1, got %d", g.Order())
	}

	// Duplicate vertex should error.
	if err := g.AddVertex("A", "typeA"); err == nil {
		t.Error("expected error for duplicate vertex")
	}
}

func TestDiGraph_AddEdge(t *testing.T) {
	g := NewDiGraph()
	g.AddVertex("A", "typeA")
	g.AddVertex("B", "typeB")

	if err := g.AddEdge("A", "B", 0, 0); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if g.Size() != 1 {
		t.Errorf("expected size 1, got %d", g.Size())
	}

	out := g.OutEdges("A")
	if len(out) != 1 {
		t.Fatalf("expected 1 outgoing edge, got %d", len(out))
	}
	if out[0].Target != "B" {
		t.Errorf("expected target B, got %q", out[0].Target)
	}

	in := g.InEdges("B")
	if len(in) != 1 {
		t.Fatalf("expected 1 incoming edge, got %d", len(in))
	}
	if in[0].Source != "A" {
		t.Errorf("expected source A, got %q", in[0].Source)
	}
}

func TestDiGraph_AddEdge_MissingVertex(t *testing.T) {
	g := NewDiGraph()
	g.AddVertex("A", "typeA")

	if err := g.AddEdge("A", "B", 0, 0); err == nil {
		t.Error("expected error for missing target vertex")
	}
	if err := g.AddEdge("C", "A", 0, 0); err == nil {
		t.Error("expected error for missing source vertex")
	}
}

func TestDiGraph_CycleAllowed(t *testing.T) {
	g := NewDiGraph()
	g.AddVertex("A", "typeA")
	g.AddVertex("B", "typeB")

	if err := g.AddEdge("A", "B", 0, 0); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Back-edge: B -> A creates a cycle. This must be allowed.
	if err := g.AddEdge("B", "A", 0, 0); err != nil {
		t.Fatalf("cycle should be allowed, got error: %v", err)
	}
	if g.Size() != 2 {
		t.Errorf("expected size 2, got %d", g.Size())
	}
}

func TestDiGraph_EdgeIndices(t *testing.T) {
	g := NewDiGraph()
	g.AddVertex("If", "n8n-nodes-base.if")
	g.AddVertex("True", "n8n-nodes-base.noOp")
	g.AddVertex("False", "n8n-nodes-base.noOp")

	g.AddEdge("If", "True", 0, 0)
	g.AddEdge("If", "False", 1, 0)

	out := g.OutEdges("If")
	if len(out) != 2 {
		t.Fatalf("expected 2 outgoing edges, got %d", len(out))
	}

	// Verify edge indices are preserved.
	for _, e := range out {
		switch e.Target {
		case "True":
			if e.SourceOutput != 0 {
				t.Errorf("True edge: expected sourceOutput 0, got %d", e.SourceOutput)
			}
		case "False":
			if e.SourceOutput != 1 {
				t.Errorf("False edge: expected sourceOutput 1, got %d", e.SourceOutput)
			}
		default:
			t.Errorf("unexpected target %q", e.Target)
		}
	}
}

func TestDiGraph_Vertex(t *testing.T) {
	g := NewDiGraph()
	g.AddVertex("A", "n8n-nodes-base.if")

	v, ok := g.Vertex("A")
	if !ok {
		t.Fatal("expected vertex A to exist")
	}
	if v.Type != "n8n-nodes-base.if" {
		t.Errorf("expected type n8n-nodes-base.if, got %q", v.Type)
	}

	_, ok = g.Vertex("Missing")
	if ok {
		t.Error("expected Missing vertex to not exist")
	}
}

func TestDiGraph_EmptyGraph(t *testing.T) {
	g := NewDiGraph()
	if g.Order() != 0 {
		t.Errorf("expected order 0, got %d", g.Order())
	}
	if g.Size() != 0 {
		t.Errorf("expected size 0, got %d", g.Size())
	}
	if len(g.OutEdges("X")) != 0 {
		t.Error("expected no outgoing edges for nonexistent vertex")
	}
	if len(g.InEdges("X")) != 0 {
		t.Error("expected no incoming edges for nonexistent vertex")
	}
}
