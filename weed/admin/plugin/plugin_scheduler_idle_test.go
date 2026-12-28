package plugin

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
)

const idleTestJobType = "s3_lifecycle"

// newIdleLaneTestPlugin runs the real lane loops, without a worker or a detection time yet.
func newIdleLaneTestPlugin(t *testing.T, dataDir string) *Plugin {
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
	if err := pluginSvc.SaveJobTypeConfig(&plugin_pb.PersistedJobTypeConfig{
		JobType:      idleTestJobType,
		AdminRuntime: &plugin_pb.AdminRuntimeConfig{Enabled: true, DetectionIntervalMinutes: 60},
	}); err != nil {
		t.Fatalf("SaveJobTypeConfig: %v", err)
	}
	return pluginSvc
}

// setNextIdleTestDetection has the lane wake for a detection. The test must have set up
// everything else, as a pass that can run the job type moves its time.
func setNextIdleTestDetection(pluginSvc *Plugin, next time.Time) {
	pluginSvc.schedulerMu.Lock()
	pluginSvc.nextDetectionAt[idleTestJobType] = next
	pluginSvc.schedulerMu.Unlock()
	pluginSvc.wakeScheduler()
}

func idleTestHello() *plugin_pb.WorkerHello {
	return &plugin_pb.WorkerHello{
		WorkerId:     "worker-a",
		Capabilities: []*plugin_pb.JobTypeCapability{{JobType: idleTestJobType, CanDetect: true}},
	}
}

// lastLanePass is when the lane loop completed its last pass.
func lastLanePass(pluginSvc *Plugin, lane SchedulerLane) time.Time {
	ls := pluginSvc.lanes[lane]
	ls.loopMu.Lock()
	defer ls.loopMu.Unlock()
	return ls.loop.lastIterationCompleted
}

// waitForLanePass waits until the lane loop has completed a pass after the given time.
func waitForLanePass(t *testing.T, pluginSvc *Plugin, lane SchedulerLane, after time.Time) {
	t.Helper()
	for deadline := after.Add(10 * time.Second); lastLanePass(pluginSvc, lane).Before(after); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the lane made no pass once the detection time had passed")
		}
	}
}

// countLanePasses counts the passes a lane loop completes within the duration, up to 50.
func countLanePasses(pluginSvc *Plugin, lane SchedulerLane, duration time.Duration) int {
	passes, last := 0, lastLanePass(pluginSvc, lane)
	for deadline := time.Now().Add(duration); time.Now().Before(deadline) && passes < 50; time.Sleep(time.Millisecond) {
		if current := lastLanePass(pluginSvc, lane); current != last {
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
			pluginSvc := newIdleLaneTestPlugin(t, t.TempDir())
			pluginSvc.registry.UpsertFromHello(idleTestHello())
			block(t, pluginSvc)

			nextDetection := time.Now().UTC().Add(100 * time.Millisecond)
			setNextIdleTestDetection(pluginSvc, nextDetection)
			waitForLanePass(t, pluginSvc, LaneLifecycle, nextDetection)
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
			pluginSvc.registry.UpsertFromHello(idleTestHello())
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

// idleTestStream is the admin side of a worker's stream that only says hello.
type idleTestStream struct {
	grpc.ServerStream
	ctx       context.Context
	hello     chan *plugin_pb.WorkerHello
	detection chan struct{}
}

func (s *idleTestStream) Context() context.Context { return s.ctx }

func (s *idleTestStream) Recv() (*plugin_pb.WorkerToAdminMessage, error) {
	select {
	case hello := <-s.hello:
		return &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_Hello{Hello: hello}}, nil
	case <-s.ctx.Done():
		return nil, io.EOF
	}
}

func (s *idleTestStream) Send(message *plugin_pb.AdminToWorkerMessage) error {
	if message.GetRunDetectionRequest() != nil {
		s.detection <- struct{}{}
	}
	return nil
}

// A worker that connects while its lane sleeps gets the detection it missed at once, not
// after the idle time of the lane.
func TestReturningWorkerWakesTheSleepingLane(t *testing.T) {
	pluginSvc := newIdleLaneTestPlugin(t, t.TempDir())
	pluginSvc.recordSchedulerRunStart(idleTestJobType) // it ran before the worker left
	missed := time.Now().UTC().Add(100 * time.Millisecond)
	setNextIdleTestDetection(pluginSvc, missed)
	waitForLanePass(t, pluginSvc, LaneLifecycle, missed)

	ctx, cancel := context.WithCancel(peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}}))
	stream := &idleTestStream{ctx: ctx, hello: make(chan *plugin_pb.WorkerHello, 1), detection: make(chan struct{}, 1)}
	stream.hello <- idleTestHello()
	streamDone := make(chan error, 1)
	go func() { streamDone <- pluginSvc.WorkerStream(stream) }()
	defer func() {
		cancel()
		<-streamDone
	}()

	select {
	case <-stream.detection:
	case err := <-streamDone:
		streamDone <- err
		t.Fatalf("the stream ended: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the missed detection did not run when the worker returned")
	}
}
