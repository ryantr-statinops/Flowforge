package graph

// ComputeCriticalPath calculates the longest-path weight (critical rank) from each node
// to any sink node using reverse topological dynamic programming.
// Higher rank indicates a node on or closer to the critical bottleneck path.
func (d *DAG) ComputeCriticalPath(topoOrder []NodeID) []int64 {
	n := len(d.NodeKeys)
	if n == 0 {
		return nil
	}

	ranks := make([]int64, n)
	for i := len(topoOrder) - 1; i >= 0; i-- {
		u := topoOrder[i]
		var maxChildRank int64
		for _, v := range d.OutEdges[u] {
			if ranks[v] > maxChildRank {
				maxChildRank = ranks[v]
			}
		}
		ranks[u] = d.Weights[u] + maxChildRank
	}

	return ranks
}
