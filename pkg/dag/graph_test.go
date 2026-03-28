package dag_test

import (
	"fmt"
	"slices"
	"testing"

	"qdrant-lite/pkg/dag"
)

func TestGraph_AddNode(t *testing.T) {
	g := dag.New()

	if err := g.AddNode("a"); err != nil {
		t.Fatalf("add node: %v", err)
	}
	if err := g.AddNode("a"); err == nil {
		t.Fatal("expected error on duplicate node")
	}
	if err := g.AddNode(""); err == nil {
		t.Fatal("expected error on empty id")
	}
}

func TestGraph_AddEdge(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")

	if err := g.AddEdge("a", "b"); err != nil {
		t.Fatalf("add edge: %v", err)
	}
	if err := g.AddEdge("a", "b"); err == nil {
		t.Fatal("expected error on duplicate edge")
	}
	if err := g.AddEdge("x", "b"); err == nil {
		t.Fatal("expected error on unknown source")
	}
	if err := g.AddEdge("a", "x"); err == nil {
		t.Fatal("expected error on unknown target")
	}
	if err := g.AddEdge("a", "a"); err == nil {
		t.Fatal("expected error on self-loop")
	}
}

func TestGraph_CycleDetection(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")

	g.AddEdge("a", "b")
	g.AddEdge("b", "c")

	if err := g.AddEdge("c", "a"); err == nil {
		t.Fatal("expected cycle error: c -> a creates a -> b -> c -> a")
	}

	// Rejected edge must not persist
	if err := g.AddEdge("c", "a"); err == nil {
		t.Fatal("rejected edge should not persist")
	}
}

func TestGraph_DiamondNoCycle(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddNode("d")

	g.AddEdge("a", "b")
	g.AddEdge("a", "c")
	g.AddEdge("b", "d")

	if err := g.AddEdge("c", "d"); err != nil {
		t.Fatalf("diamond is valid DAG: %v", err)
	}
}

func TestGraph_TopologicalSort(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddNode("d")

	g.AddEdge("a", "b")
	g.AddEdge("a", "c")
	g.AddEdge("b", "d")
	g.AddEdge("c", "d")

	g.Freeze()
	order, err := g.TopologicalSort()
	if err != nil {
		t.Fatalf("topological sort: %v", err)
	}

	pos := make(map[string]int, len(order))
	for i, id := range order {
		pos[id] = i
	}

	edges := [][2]string{{"a", "b"}, {"a", "c"}, {"b", "d"}, {"c", "d"}}
	for _, e := range edges {
		if pos[e[0]] >= pos[e[1]] {
			t.Errorf("edge %s -> %s violated: pos %d >= %d", e[0], e[1], pos[e[0]], pos[e[1]])
		}
	}
}

func TestGraph_TopologicalSort_SingleNode(t *testing.T) {
	g := dag.New()
	g.AddNode("only")
	g.Freeze()

	order, err := g.TopologicalSort()
	if err != nil {
		t.Fatalf("topological sort: %v", err)
	}
	if len(order) != 1 || order[0] != "only" {
		t.Fatalf("expected [only], got %v", order)
	}
}

func TestGraph_TopologicalSort_Empty(t *testing.T) {
	g := dag.New()
	g.Freeze()

	order, err := g.TopologicalSort()
	if err != nil {
		t.Fatalf("topological sort: %v", err)
	}
	if len(order) != 0 {
		t.Fatalf("expected empty, got %v", order)
	}
}

func TestGraph_TopologicalSort_RequiresFrozen(t *testing.T) {
	g := dag.New()
	g.AddNode("a")

	if _, err := g.TopologicalSort(); err == nil {
		t.Fatal("expected ErrNotFrozen")
	}
}

func TestGraph_Ready(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")

	g.AddEdge("a", "b")
	g.AddEdge("a", "c")

	ready := g.Ready(nil)
	if len(ready) != 1 || ready[0] != "a" {
		t.Fatalf("expected [a], got %v", ready)
	}

	ready = g.Ready(map[string]bool{"a": true})
	slices.Sort(ready)
	if len(ready) != 2 {
		t.Fatalf("expected [b c], got %v", ready)
	}
}

func TestGraph_Ready_ExcludesDone(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddEdge("a", "b")

	done := map[string]bool{"a": true, "b": true}
	ready := g.Ready(done)
	if len(ready) != 0 {
		t.Fatalf("expected empty, got %v", ready)
	}
}

func TestGraph_Dependents(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddNode("d")

	g.AddEdge("a", "b")
	g.AddEdge("b", "c")
	g.AddEdge("a", "d")

	deps := g.Dependents("a")
	slices.Sort(deps)
	if len(deps) != 3 {
		t.Fatalf("expected [b c d], got %v", deps)
	}

	deps = g.Dependents("d")
	if len(deps) != 0 {
		t.Fatalf("expected [], got %v", deps)
	}
}

func TestGraph_Dependents_Diamond(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")
	g.AddNode("d")

	g.AddEdge("a", "b")
	g.AddEdge("a", "c")
	g.AddEdge("b", "d")
	g.AddEdge("c", "d")

	deps := g.Dependents("b")
	if len(deps) != 1 || deps[0] != "d" {
		t.Fatalf("expected [d], got %v", deps)
	}
}

func TestGraph_Freeze(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.Freeze()

	if err := g.AddNode("b"); err == nil {
		t.Fatal("expected ErrGraphFrozen on AddNode after Freeze")
	}
	if err := g.AddEdge("a", "b"); err == nil {
		t.Fatal("expected ErrGraphFrozen on AddEdge after Freeze")
	}
}

func TestGraph_Nodes(t *testing.T) {
	g := dag.New()
	g.AddNode("x")
	g.AddNode("y")
	g.AddNode("z")

	var ids []string
	for id := range g.Nodes() {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	if len(ids) != 3 || ids[0] != "x" || ids[1] != "y" || ids[2] != "z" {
		t.Fatalf("expected [x y z], got %v", ids)
	}
}

func TestGraph_Nodes_EarlyBreak(t *testing.T) {
	g := dag.New()
	g.AddNode("a")
	g.AddNode("b")
	g.AddNode("c")

	count := 0
	for range g.Nodes() {
		count++
		if count == 1 {
			break
		}
	}
	if count != 1 {
		t.Fatalf("expected 1 iteration, got %d", count)
	}
}

func BenchmarkGraph_AddEdge(b *testing.B) {
	for b.Loop() {
		g := dag.New()
		for i := range 100 {
			g.AddNode(fmt.Sprintf("n%d", i))
		}
		for i := range 99 {
			g.AddEdge(fmt.Sprintf("n%d", i), fmt.Sprintf("n%d", i+1))
		}
	}
}

func BenchmarkGraph_TopologicalSort(b *testing.B) {
	g := dag.New()
	for i := range 1000 {
		g.AddNode(fmt.Sprintf("n%d", i))
	}
	for i := range 999 {
		g.AddEdge(fmt.Sprintf("n%d", i), fmt.Sprintf("n%d", i+1))
	}
	g.Freeze()

	for b.Loop() {
		g.TopologicalSort()
	}
}

func BenchmarkGraph_CycleDetection(b *testing.B) {
	g := dag.New()
	for i := range 100 {
		g.AddNode(fmt.Sprintf("n%d", i))
	}
	for i := range 99 {
		g.AddEdge(fmt.Sprintf("n%d", i), fmt.Sprintf("n%d", i+1))
	}

	for b.Loop() {
		g.AddEdge("n99", "n0")
	}
}
