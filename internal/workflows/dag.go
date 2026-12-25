package workflows

import (
	"container/heap"
	"fmt"
	"sort"
)

// TopologicalSort returns a deterministic topological order of task keys
// (lexicographically smallest ready task first). It returns an error naming
// the tasks involved when the graph contains a cycle or an unknown dependency.
func TopologicalSort(def *Definition) ([]string, error) {
	indegree := make(map[string]int, len(def.Tasks))
	dependents := make(map[string][]string, len(def.Tasks))
	for key := range def.Tasks {
		indegree[key] = 0
	}
	for key, task := range def.Tasks {
		seen := map[string]bool{}
		for _, dep := range task.DependsOn {
			if seen[dep] {
				continue
			}
			seen[dep] = true
			if _, ok := def.Tasks[dep]; !ok {
				return nil, fmt.Errorf("task %q depends on unknown task %q", key, dep)
			}
			indegree[key]++
			dependents[dep] = append(dependents[dep], key)
		}
	}
	ready := &stringHeap{}
	heap.Init(ready)
	for key, deg := range indegree {
		if deg == 0 {
			heap.Push(ready, key)
		}
	}
	order := make([]string, 0, len(def.Tasks))
	for ready.Len() > 0 {
		key := heap.Pop(ready).(string)
		order = append(order, key)
		for _, d := range dependents[key] {
			indegree[d]--
			if indegree[d] == 0 {
				heap.Push(ready, d)
			}
		}
	}
	if len(order) != len(def.Tasks) {
		var cyclic []string
		for key, deg := range indegree {
			if deg > 0 {
				cyclic = append(cyclic, key)
			}
		}
		sort.Strings(cyclic)
		return nil, fmt.Errorf("dependency cycle detected involving tasks: %v", cyclic)
	}
	return order, nil
}

// Ancestors returns the set of transitive dependencies of taskKey.
func Ancestors(def *Definition, taskKey string) map[string]bool {
	out := map[string]bool{}
	task, ok := def.Tasks[taskKey]
	if !ok {
		return out
	}
	stack := append([]string(nil), task.DependsOn...)
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if out[n] {
			continue
		}
		dep, ok := def.Tasks[n]
		if !ok {
			continue
		}
		out[n] = true
		stack = append(stack, dep.DependsOn...)
	}
	return out
}

// Roots returns the sorted task keys without dependencies.
func Roots(def *Definition) []string {
	var roots []string
	for key, task := range def.Tasks {
		if len(task.DependsOn) == 0 {
			roots = append(roots, key)
		}
	}
	sort.Strings(roots)
	return roots
}

type stringHeap []string

func (h stringHeap) Len() int           { return len(h) }
func (h stringHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h stringHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *stringHeap) Push(x any)        { *h = append(*h, x.(string)) }
func (h *stringHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
