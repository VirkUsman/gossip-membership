package simnet

import "container/heap"

// event is one scheduled action on the virtual clock. Ties on time run in
// scheduling order, which keeps a run deterministic.
type event struct {
	at  int64 // nanoseconds since the simulation epoch
	seq uint64
	fn  func()
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	*h = old[:n-1]
	return e
}

func (h *eventHeap) schedule(e *event) { heap.Push(h, e) }
func (h *eventHeap) next() *event      { return heap.Pop(h).(*event) }
func (h eventHeap) peek() *event {
	if len(h) == 0 {
		return nil
	}
	return h[0]
}
