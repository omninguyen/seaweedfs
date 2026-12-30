package plugin

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/stretchr/testify/require"
)

// keyRecorder is a worker that records the jobs it runs by dedupe key. No job
// ends before limit jobs have run at the same time, which full reports.
type keyRecorder struct {
	limit         int
	full          chan struct{}
	onFull        func()
	mu            sync.Mutex
	started       map[string][]string
	running       map[string]int
	total, peak   int
	sameKeyAtOnce bool
}

func (k *keyRecorder) serve(p *Plugin, jobType string, succeed bool) {
	p.registry.UpsertFromHello(&plugin_pb.WorkerHello{WorkerId: "w", Capabilities: []*plugin_pb.JobTypeCapability{{
		JobType: jobType, CanExecute: true, MaxExecutionConcurrency: 8,
	}}})
	session := &streamSession{workerID: "w", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 64), done: make(chan struct{})}
	p.putSession(session)
	go func() {
		for {
			select {
			case <-p.shutdownCh:
				return
			case message := <-session.outgoing:
				if request := message.GetExecuteJobRequest(); request != nil {
					k.start(request.Job)
					go func() {
						<-k.full
						time.Sleep(5 * time.Millisecond)
						k.end(request.Job)
						p.handleJobCompleted(&plugin_pb.JobCompleted{
							RequestId: request.RequestId, JobId: request.Job.JobId, JobType: jobType, Success: succeed,
						}, nil)
					}()
				}
			}
		}
	}()
}

func (k *keyRecorder) start(job *plugin_pb.JobSpec) {
	k.mu.Lock()
	defer k.mu.Unlock()
	key := job.DedupeKey
	k.started[key] = append(k.started[key], job.Summary)
	k.running[key]++
	k.total++
	if k.total > k.peak {
		k.peak = k.total
		if k.peak == k.limit {
			if k.onFull != nil {
				k.onFull()
			}
			close(k.full)
		}
	}
	k.sameKeyAtOnce = k.sameKeyAtOnce || (key != "" && k.running[key] > 1)
}

func (k *keyRecorder) end(job *plugin_pb.JobSpec) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.running[job.DedupeKey]--
	k.total--
}

// One ec_balance detection can propose several moves for one volume. All of them
// run, in the order proposed, but never two at once. Other jobs do not wait.
func TestJobsWithOneDedupeKeyRunInTurn(t *testing.T) {
	const jobType = "ec_balance"
	for _, tc := range []struct {
		name                       string
		limit                      int
		succeed                    bool
		closeWindow                bool
		success, failure, canceled int
	}{
		{name: "jobs succeed", limit: 4, succeed: true, success: 8},
		{name: "jobs fail", limit: 4, failure: 8},
		{name: "limit of one job", limit: 1, succeed: true, success: 8},
		{name: "window closes", limit: 4, succeed: true, closeWindow: true, success: 4, canceled: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(Options{})
			require.NoError(t, err)
			defer p.Shutdown()
			worker := &keyRecorder{limit: tc.limit, full: make(chan struct{}), started: make(map[string][]string), running: make(map[string]int)}

			var proposals []*plugin_pb.JobProposal
			for i, key := range []string{"volume-7", "volume-7", "volume-7", "volume-7", "volume-8", "volume-9", "", ""} {
				proposals = append(proposals, &plugin_pb.JobProposal{ProposalId: fmt.Sprint(i), Summary: fmt.Sprint(i), DedupeKey: key})
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if tc.closeWindow {
				worker.onFull = cancel
			}
			worker.serve(p, jobType, tc.succeed)
			success, failure, canceled := p.dispatchScheduledProposals(ctx, jobType, proposals, &plugin_pb.ClusterContext{}, schedulerPolicy{
				ExecutionConcurrency: tc.limit, PerWorkerConcurrency: 8, ExecutionTimeout: time.Minute,
				ExecutorReserveBackoff: time.Millisecond, OrphanRehomeGrace: time.Second,
			})

			require.Equal(t, []int{tc.success, tc.failure, tc.canceled}, []int{success, failure, canceled})
			require.False(t, worker.sameKeyAtOnce, "two jobs with one dedupe key ran at the same time")
			require.Equal(t, tc.limit, worker.peak)
			moves := worker.started["volume-7"]
			require.Equal(t, []string{"0", "1", "2", "3"}[:len(moves)], moves)
		})
	}
}

func TestJobReturnedToItsQueueDoesNotWaitForItself(t *testing.T) {
	queues := newWorkerJobQueues()
	first, second := &plugin_pb.JobSpec{JobId: "1", DedupeKey: "volume-7"}, &plugin_pb.JobSpec{JobId: "2", DedupeKey: "volume-7"}
	queues.add("w", first)
	queues.add("w", second)
	take := func() *queuedJob {
		var item *queuedJob
		item, queues.q["w"] = popFront(queues.q["w"])
		queues.remaining--
		return item
	}

	item := take()
	require.True(t, queues.isEmpty())
	queues.push(item.home, item.job)
	item = take()
	require.Equal(t, first, item.job)

	queues.finish(item)
	item = take()
	require.Equal(t, second, item.job)
	queues.finish(item)
	require.True(t, queues.isEmpty())

	queues.add("w", first)
	queues.add("w", second)
	require.Len(t, queues.drain(), 2, "a job that waits for its turn is canceled with the rest")
}
