package scheduler

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"
)

func BenchmarkReactiveDispatch50Tasks(b *testing.B) {
	tasks := make([]TaskSubmission, 50)
	for i := 0; i < 50; i++ {
		var deps []string
		if i > 0 {
			deps = []string{"t_" + strconv.Itoa(i-1)}
		}
		tasks[i] = TaskSubmission{
			TaskID:              "t_" + strconv.Itoa(i),
			Entrypoint:          "m:fn",
			Params:              json.RawMessage(`{}`),
			Dependencies:        deps,
			EstimatedDurationMs: 10,
		}
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		reg := NewRegistry(15 * time.Second)
		mgr := NewManager(reg, nil, nil)
		assigned := make(chan TaskAssignment, 1)
		reg.Register(&WorkerSession{
			WorkerID:      "w1",
			TotalCPUCores: 8,
			TotalMemoryMB: 8192,
			PushAssignment: func(a TaskAssignment) error {
				assigned <- a
				return nil
			},
		})

		ctx, cancel := context.WithCancel(context.Background())
		go mgr.RunLoop(ctx)

		_, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
			WorkflowID: "bench_wf_" + strconv.Itoa(i),
			Name:       "bench50",
			Version:    "1.0.0",
			Tasks:      tasks,
		})
		if err != nil {
			b.Fatalf("submit error: %v", err)
		}

		for step := 0; step < 50; step++ {
			a := <-assigned
			if err := mgr.HandleTaskReport(ctx, &TaskReport{
				LeaseID: a.LeaseID,
				TaskID:  a.TaskID,
				Status:  "SUCCESS",
			}); err != nil {
				b.Fatalf("report error: %v", err)
			}
		}
		cancel()
	}
}
