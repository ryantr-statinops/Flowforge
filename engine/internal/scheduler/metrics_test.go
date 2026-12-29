package scheduler

import (
	"testing"
	"time"
)

func TestMetricsSnapshotStartsAtZero(t *testing.T) {
	mgr := NewManager(NewRegistry(time.Second), nil, nil)
	snap := mgr.MetricsSnapshot()
	if snap.TasksDispatched != 0 || snap.TasksCompleted != 0 || snap.TasksFailed != 0 ||
		snap.TasksCached != 0 || snap.TasksRetried != 0 || snap.LeasesExpired != 0 {
		t.Fatalf("expected zero snapshot, got %+v", snap)
	}
}
