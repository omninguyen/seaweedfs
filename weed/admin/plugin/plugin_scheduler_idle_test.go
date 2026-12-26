package plugin

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
)

const idleTestJobType = "s3_lifecycle"

// newIdleLaneTestPlugin runs the real lane loops with one worker for the lifecycle lane,
// whose next detection is at nextDetection.
func newIdleLaneTestPlugin(t *testing.T, dataDir string, nextDetection time.Time) *Plugin {
	t.Helper()
	pluginSvc, err := New(Options{
		DataDir: dataDir,
		ClusterContextProvider: func(context.Context) (*plugin_pb.ClusterContext, error) {
			return &plugin_pb.ClusterContext{}, nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(pluginSvc.Shutdown)
	pluginSvc.schedulerMu.Lock()
	pluginSvc.nextDetectionAt[idleTestJobType] = nextDetection
	pluginSvc.schedulerMu.Unlock()
	connectIdleTestWorker(pluginSvc)
	if err := pluginSvc.SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{
		JobType:      idleTestJobType,
		AdminRuntime: &plugin_pb.AdminRuntimeConfig{Enabled: true, DetectionIntervalMinutes: 60},
	}); err != nil {
		t.Fatalf("SaveJobTypeConfig: %v", err)
	}
	return pluginSvc
}

func connectIdleTestWorker(pluginSvc *Plugin) {
	pluginSvc.registry.UpsertFromHello(&plugin_pb.WorkerHello{
		WorkerId:     "worker-a",
		Capabilities: []*plugin_pb.JobTypeCapability{{JobType: idleTestJobType, CanDetect: true}},
	})
}

// countLanePasses counts the passes a lane loop completes within the duration, up to 50.
func countLanePasses(pluginSvc *Plugin, lane SchedulerLane, duration time.Duration) int {
	ls := pluginSvc.lanes[lane]
	lastPass := func() time.Time {
		ls.loopMu.Lock()
		defer ls.loopMu.Unlock()
		return ls.loop.lastIterationCompleted
	}
	passes, last := 0, lastPass()
	for deadline := time.Now().Add(duration); time.Now().Before(deadline) && passes < 50; time.Sleep(time.Millisecond) {
		if current := lastPass(); current != last {
			passes, last = passes+1, current
		}
	}
	return passes
}

// A detection time that passes while nothing can run the job type must not keep the lane
// loop awake.
func TestLaneLoopSleepsWhenAPastDueJobTypeCannotRun(t *testing.T) {
	for name, block := range map[string]func(t *testing.T, pluginSvc *Plugin){
		"last worker left": func(_ *testing.T, pluginSvc *Plugin) {
			pluginSvc.registry.Remove("worker-a")
		},
		"config cannot be read": func(t *testing.T, pluginSvc *Plugin) {
			path := filepath.Join(pluginSvc.store.baseDir, jobTypesDirName, idleTestJobType, configPBFileName)
			if err := os.WriteFile(path, []byte("not a config"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pluginSvc := newIdleLaneTestPlugin(t, t.TempDir(), time.Now().UTC().Add(300*time.Millisecond))
			block(t, pluginSvc)

			time.Sleep(400 * time.Millisecond) // the detection time passes
			if passes := countLanePasses(pluginSvc, LaneLifecycle, 500*time.Millisecond); passes > 3 {
				t.Fatalf("the lane made %d passes in half a second with nothing to run", passes)
			}
		})
	}
}

// A worker that comes back runs what fell due while it was away, and a detection that is
// not due yet keeps its time.
func TestReturningWorkerKeepsTheDetectionSchedule(t *testing.T) {
	now := time.Now().UTC()
	for name, test := range map[string]struct {
		nextDetection time.Time
		wantDue       bool
	}{
		"fell due while away": {now.Add(-time.Minute), true},
		"not due yet":         {now.Add(time.Hour), false},
	} {
		t.Run(name, func(t *testing.T) {
			pluginSvc, err := New(Options{}) // no lane loops
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer pluginSvc.Shutdown()
			if err := pluginSvc.SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{
				JobType:      idleTestJobType,
				AdminRuntime: &plugin_pb.AdminRuntimeConfig{Enabled: true, DetectionIntervalMinutes: 60},
			}); err != nil {
				t.Fatalf("SaveJobTypeConfig: %v", err)
			}
			pluginSvc.recordSchedulerRunStart(idleTestJobType)
			pluginSvc.nextDetectionAt[idleTestJobType] = test.nextDetection
			ls := pluginSvc.lanes[LaneLifecycle]

			pluginSvc.runLaneSchedulerIteration(ls)
			connectIdleTestWorker(pluginSvc)
			_, due := pluginSvc.collectDueJobTypes(ls, []string{idleTestJobType})
			if got := len(due) == 1; got != test.wantDue {
				t.Fatalf("due after the worker returned = %v, want %v", got, test.wantDue)
			}
			if next := pluginSvc.nextDetectionAt[idleTestJobType]; !test.wantDue && !next.Equal(test.nextDetection) {
				t.Fatalf("next detection moved from %v to %v", test.nextDetection, next)
			}
		})
	}
}
