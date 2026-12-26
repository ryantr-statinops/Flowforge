package scheduler

// MetricsSnapshot is a point-in-time copy of the Manager's task lifecycle
// counters. It carries no workflow or task identifiers, so it is safe to
// render as Prometheus metrics without label cardinality concerns.
type MetricsSnapshot struct {
	TasksDispatched uint64
	TasksCompleted  uint64
	TasksFailed     uint64
	TasksCached     uint64
	TasksRetried    uint64
	LeasesExpired   uint64
	ActiveLeases    int
	ActiveWorkflows int
}

// MetricsSnapshot returns the current task lifecycle counters.
func (m *Manager) MetricsSnapshot() MetricsSnapshot {
	m.mu.RLock()
	activeWorkflows := len(m.activeIDs)
	m.mu.RUnlock()
	return MetricsSnapshot{
		TasksDispatched: m.tasksDispatched.Load(),
		TasksCompleted:  m.tasksCompleted.Load(),
		TasksFailed:     m.tasksFailed.Load(),
		TasksCached:     m.tasksCached.Load(),
		TasksRetried:    m.tasksRetried.Load(),
		LeasesExpired:   m.leasesExpired.Load(),
		ActiveLeases:    m.registry.ActiveLeaseCountTotal(),
		ActiveWorkflows: activeWorkflows,
	}
}
