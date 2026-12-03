package graph

// ReadyItem represents a schedulable node prioritized by critical rank and explicit priority.
type ReadyItem struct {
	CriticalRank int64
	Priority     int32
	ID           NodeID
}

// ReadyHeap is a typed, zero-boxing binary max-heap for ready DAG nodes.
// Avoiding container/heap's `any` interface prevents heap allocations during Push/Pop.
type ReadyHeap struct {
	items []ReadyItem
}

// NewReadyHeap constructs a ReadyHeap pre-allocated with the given initial capacity.
func NewReadyHeap(capacity int) *ReadyHeap {
	if capacity < 0 {
		capacity = 0
	}
	return &ReadyHeap{
		items: make([]ReadyItem, 0, capacity),
	}
}

// Len returns the number of items currently in the heap.
func (h *ReadyHeap) Len() int {
	return len(h.items)
}

// Push inserts an item into the max-heap in O(log n) with zero allocations within capacity.
func (h *ReadyHeap) Push(item ReadyItem) {
	h.items = append(h.items, item)
	h.siftUp(len(h.items) - 1)
}

// Pop removes and returns the highest-priority ReadyItem in O(log n).
func (h *ReadyHeap) Pop() (ReadyItem, bool) {
	n := len(h.items)
	if n == 0 {
		return ReadyItem{}, false
	}
	top := h.items[0]
	last := h.items[n-1]
	h.items = h.items[:n-1]
	if n-1 > 0 {
		h.items[0] = last
		h.siftDown(0)
	}
	return top, true
}

// Peek returns the highest-priority ReadyItem without removing it.
func (h *ReadyHeap) Peek() (ReadyItem, bool) {
	if len(h.items) == 0 {
		return ReadyItem{}, false
	}
	return h.items[0], true
}

func (h *ReadyHeap) higher(i, j int) bool {
	a, b := h.items[i], h.items[j]
	if a.CriticalRank != b.CriticalRank {
		return a.CriticalRank > b.CriticalRank
	}
	if a.Priority != b.Priority {
		return a.Priority > b.Priority
	}
	return a.ID < b.ID
}

func (h *ReadyHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		if !h.higher(idx, parent) {
			break
		}
		h.items[idx], h.items[parent] = h.items[parent], h.items[idx]
		idx = parent
	}
}

func (h *ReadyHeap) siftDown(idx int) {
	n := len(h.items)
	for {
		left := 2*idx + 1
		if left >= n {
			break
		}
		best := left
		right := left + 1
		if right < n && h.higher(right, left) {
			best = right
		}
		if !h.higher(best, idx) {
			break
		}
		h.items[idx], h.items[best] = h.items[best], h.items[idx]
		idx = best
	}
}
