package dag

import (
	"errors"
	"fmt"
	"iter"
	"sync/atomic"
)

var (
	ErrEmptyID       = errors.New("node id must not be empty")
	ErrDuplicateNode = errors.New("duplicate node")
	ErrDuplicateEdge = errors.New("duplicate edge")
	ErrUnknownNode   = errors.New("unknown node")
	ErrCycle         = errors.New("edge would create cycle")
	ErrGraphFrozen   = errors.New("graph is frozen")
	ErrNotFrozen     = errors.New("graph must be frozen before this operation")
)

type Graph struct {
	nodes   map[string]bool
	forward map[string][]string
	reverse map[string][]string
	frozen  atomic.Bool
}

func New() *Graph {
	return &Graph{
		nodes:   make(map[string]bool),
		forward: make(map[string][]string),
		reverse: make(map[string][]string),
	}
}

func (g *Graph) AddNode(id string) error {
	if g.frozen.Load() {
		return ErrGraphFrozen
	}
	if id == "" {
		return ErrEmptyID
	}
	if g.nodes[id] {
		return fmt.Errorf("%w: %s", ErrDuplicateNode, id)
	}
	g.nodes[id] = true
	return nil
}

func (g *Graph) AddEdge(from, to string) error {
	if g.frozen.Load() {
		return ErrGraphFrozen
	}
	if !g.nodes[from] {
		return fmt.Errorf("%w: %s", ErrUnknownNode, from)
	}
	if !g.nodes[to] {
		return fmt.Errorf("%w: %s", ErrUnknownNode, to)
	}
	if from == to {
		return fmt.Errorf("%w: self-loop on %s", ErrCycle, from)
	}
	for _, n := range g.forward[from] {
		if n == to {
			return fmt.Errorf("%w: %s -> %s", ErrDuplicateEdge, from, to)
		}
	}
	if g.wouldCycle(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrCycle, from, to)
	}
	g.forward[from] = append(g.forward[from], to)
	g.reverse[to] = append(g.reverse[to], from)
	return nil
}

// DFS three-color cycle detection (Cormen et al., CLRS).
// Does not mutate the graph — the candidate edge is checked
// without insertion to avoid races during concurrent AddEdge.
func (g *Graph) wouldCycle(from, to string) bool {
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[string]int, len(g.nodes))

	var dfs func(string) bool
	dfs = func(node string) bool {
		color[node] = gray
		neighbors := g.forward[node]
		if node == from {
			// Include the candidate edge without mutating the adjacency list
			neighbors = append(append([]string(nil), neighbors...), to)
		}
		for _, next := range neighbors {
			switch color[next] {
			case gray:
				return true
			case white:
				if dfs(next) {
					return true
				}
			}
		}
		color[node] = black
		return false
	}
	return dfs(from)
}

// Kahn (1962) — BFS topological sort with in-degree counting
func (g *Graph) TopologicalSort() ([]string, error) {
	if !g.frozen.Load() {
		return nil, ErrNotFrozen
	}

	inDegree := make(map[string]int, len(g.nodes))
	for id := range g.nodes {
		inDegree[id] = len(g.reverse[id])
	}

	queue := make([]string, 0, len(g.nodes))
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	order := make([]string, 0, len(g.nodes))
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		order = append(order, node)
		for _, next := range g.forward[node] {
			inDegree[next]--
			if inDegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}

	if len(order) != len(g.nodes) {
		return nil, fmt.Errorf("%w: graph has %d nodes but sorted %d", ErrCycle, len(g.nodes), len(order))
	}
	return order, nil
}

func (g *Graph) Ready(done map[string]bool) []string {
	var ready []string
	for id := range g.nodes {
		if done[id] {
			continue
		}
		allMet := true
		for _, dep := range g.reverse[id] {
			if !done[dep] {
				allMet = false
				break
			}
		}
		if allMet {
			ready = append(ready, id)
		}
	}
	return ready
}

// Dependents returns all nodes transitively reachable from id via forward edges.
func (g *Graph) Dependents(id string) []string {
	visited := make(map[string]bool)
	var result []string

	var dfs func(string)
	dfs = func(node string) {
		for _, next := range g.forward[node] {
			if !visited[next] {
				visited[next] = true
				result = append(result, next)
				dfs(next)
			}
		}
	}
	dfs(id)
	return result
}

func (g *Graph) Freeze() {
	g.frozen.Store(true)
}

func (g *Graph) Nodes() iter.Seq[string] {
	return func(yield func(string) bool) {
		for id := range g.nodes {
			if !yield(id) {
				return
			}
		}
	}
}

func (g *Graph) NodeCount() int {
	return len(g.nodes)
}
