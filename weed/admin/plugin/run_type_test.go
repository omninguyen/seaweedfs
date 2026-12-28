package plugin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/stretchr/testify/require"
)

const runTypeTestJobType = "vacuum"

// serveRunTypeWorker proposes one piece of work and runs every job it is given,
// failing the first failures of them.
func serveRunTypeWorker(p *Plugin, failures int) {
	p.registry.UpsertFromHello(&plugin_pb.WorkerHello{
		WorkerId: "worker-a",
		Capabilities: []*plugin_pb.JobTypeCapability{{
			JobType: runTypeTestJobType, CanDetect: true, CanExecute: true, MaxDetectionConcurrency: 1, MaxExecutionConcurrency: 1,
		}},
	})
	session := &streamSession{workerID: "worker-a", outgoing: make(chan *plugin_pb.AdminToWorkerMessage, 16), done: make(chan struct{})}
	p.putSession(session)
	go func() {
		for {
			select {
			case <-p.shutdownCh:
				return
			case request := <-session.outgoing:
				if request.GetRunDetectionRequest() != nil {
					p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_DetectionProposals{
						DetectionProposals: &plugin_pb.DetectionProposals{RequestId: request.RequestId, JobType: runTypeTestJobType, Proposals: []*plugin_pb.JobProposal{
							{ProposalId: "p1", JobType: runTypeTestJobType, DedupeKey: "k1"},
						}},
					}})
					p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_DetectionComplete{
						DetectionComplete: &plugin_pb.DetectionComplete{RequestId: request.RequestId, JobType: runTypeTestJobType, Success: true, TotalProposals: 1},
					}})
				} else if execute := request.GetExecuteJobRequest(); execute != nil {
					completed := &plugin_pb.JobCompleted{RequestId: request.RequestId, JobId: execute.Job.JobId, JobType: runTypeTestJobType, Success: true}
					if failures > 0 {
						failures--
						completed.Success, completed.ErrorMessage = false, "disk full"
					}
					p.handleWorkerMessage(session, &plugin_pb.WorkerToAdminMessage{Body: &plugin_pb.WorkerToAdminMessage_JobCompleted{JobCompleted: completed}})
				}
			}
		}
	}()
}

// A job is recorded with what started its run, in the job list, in its detail and in the
// run history, and keeps it through a failed attempt and a restart of the admin.
func TestJobsRecordTheirRunType(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
		start    func(t *testing.T, p *Plugin)
		want     RunType
		idPrefix string
		runs     int
	}{
		{
			name:     "schedule",
			failures: 1,
			start: func(t *testing.T, p *Plugin) {
				p.runJobTypeIteration(runTypeTestJobType, schedulerPolicy{
					DetectionTimeout: 10 * time.Second, ExecutionTimeout: 10 * time.Second, JobTypeMaxRuntime: time.Minute, MaxResults: 10,
					ExecutionConcurrency: 1, PerWorkerConcurrency: 1, ExecutorReserveBackoff: time.Millisecond, RetryLimit: 1, RetryBackoff: 300 * time.Millisecond,
				})
			},
			want:     RunTypeScheduled,
			idPrefix: "vacuum-scheduled-",
			runs:     2,
		},
		{
			name: "run button",
			start: func(t *testing.T, p *Plugin) {
				proposals, err := p.RunDetection(context.Background(), runTypeTestJobType, &plugin_pb.ClusterContext{}, 10)
				require.NoError(t, err)
				success, _, _ := p.DispatchProposals(context.Background(), runTypeTestJobType, proposals, &plugin_pb.ClusterContext{})
				require.Equal(t, 1, success)
			},
			want:     RunTypeManual,
			idPrefix: "vacuum-manual-",
			runs:     1,
		},
		{
			name: "one job executed on request",
			start: func(t *testing.T, p *Plugin) {
				_, err := p.ExecuteJob(context.Background(), &plugin_pb.JobSpec{JobId: "my-job", JobType: runTypeTestJobType}, &plugin_pb.ClusterContext{}, 1)
				require.NoError(t, err)
			},
			want:     RunTypeManual,
			idPrefix: "my-job",
			runs:     1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			p, err := New(Options{DataDir: dataDir, ClusterContextProvider: func(context.Context) (*plugin_pb.ClusterContext, error) {
				return &plugin_pb.ClusterContext{}, nil
			}})
			require.NoError(t, err)
			serveRunTypeWorker(p, tc.failures)
			tc.start(t, p)

			check := func(p *Plugin) string {
				// a job is recorded only after its run got the answer
				var records []JobRunRecord
				require.Eventually(t, func() bool {
					history, err := p.LoadRunHistory(runTypeTestJobType)
					require.NoError(t, err)
					records = append(history.SuccessfulRuns, history.ErrorRuns...)
					return len(records) == tc.runs
				}, 10*time.Second, time.Millisecond)
				for _, record := range records {
					require.Equal(t, tc.want, record.RunType)
				}

				jobs := p.ListTrackedJobs(runTypeTestJobType, "", 0)
				require.Len(t, jobs, 1)
				require.Equal(t, StateSucceeded, jobs[0].State)
				require.Equal(t, tc.want, jobs[0].RunType)
				require.True(t, strings.HasPrefix(jobs[0].JobID, tc.idPrefix), jobs[0].JobID)

				detail, found, err := p.BuildJobDetail(jobs[0].JobID, 10, 0)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, tc.want, detail.Job.RunType)
				stored, err := p.store.LoadJobDetail(jobs[0].JobID)
				require.NoError(t, err)
				require.Equal(t, tc.want, stored.RunType)
				return jobs[0].JobID
			}
			check(p)
			p.Shutdown()

			restarted, err := New(Options{DataDir: dataDir})
			require.NoError(t, err)
			defer restarted.Shutdown()
			jobID := check(restarted)

			// once the job itself is pruned, its detail comes from the run history
			restarted.jobsMu.Lock()
			delete(restarted.jobs, jobID)
			restarted.jobsMu.Unlock()
			require.NoError(t, restarted.store.DeleteJobDetail(jobID))
			detail, found, err := restarted.BuildJobDetail(jobID, 10, 0)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, tc.want, detail.Job.RunType)
		})
	}
}

// A job has its run type from the moment it is queued, so one that never starts has it too.
func TestQueuedAndCanceledJobsRecordTheirRunType(t *testing.T) {
	p, err := New(Options{DataDir: t.TempDir()})
	require.NoError(t, err)
	defer p.Shutdown()

	job := &plugin_pb.JobSpec{JobId: "job-1", JobType: runTypeTestJobType}
	p.trackExecutionQueued(job, RunTypeManual)
	for _, state := range []string{"job_state_pending", StateCanceled} {
		tracked, ok := p.GetTrackedJob("job-1")
		require.True(t, ok)
		require.Equal(t, state, tracked.State)
		require.Equal(t, RunTypeManual, tracked.RunType)
		stored, err := p.store.LoadJobDetail("job-1")
		require.NoError(t, err)
		require.Equal(t, state, stored.State)
		require.Equal(t, RunTypeManual, stored.RunType)
		p.cancelQueuedJob(job, context.Canceled)
	}

	// a stored detail without it is completed from the job list
	p.persistJobDetailSnapshot("job-1", func(detail *TrackedJob) bool {
		detail.RunType = ""
		return true
	})
	detail, found, err := p.BuildJobDetail("job-1", 10, 0)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, RunTypeManual, detail.Job.RunType)
}

// Files written before the field existed load as they are, and the run type of their jobs
// stays empty rather than being guessed from the job id.
func TestJobsRecordedWithoutRunTypeStayWithout(t *testing.T) {
	dataDir := t.TempDir()
	write := func(content string, path ...string) {
		file := filepath.Join(append([]string{dataDir, "plugin"}, path...)...)
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
		require.NoError(t, os.WriteFile(file, []byte(content), 0o644))
	}
	write(`[{"job_id":"vacuum-scheduled-1-0","job_type":"vacuum","request_id":"r1","worker_id":"worker-a","state":"succeeded","progress":100}]`,
		"jobs", "tracked_jobs.json")
	write(`{"job_type":"vacuum","successful_runs":[{"run_id":"r1","job_id":"vacuum-scheduled-1-0","job_type":"vacuum","worker_id":"worker-a","outcome":"success"}],"error_runs":[]}`,
		"job_types", "vacuum", "runs.json")

	p, err := New(Options{DataDir: dataDir})
	require.NoError(t, err)
	defer p.Shutdown()
	jobs := p.ListTrackedJobs(runTypeTestJobType, "", 0)
	require.Len(t, jobs, 1)
	require.Empty(t, jobs[0].RunType)
	history, err := p.LoadRunHistory(runTypeTestJobType)
	require.NoError(t, err)
	require.Len(t, history.SuccessfulRuns, 1)
	require.Empty(t, history.SuccessfulRuns[0].RunType)
}

// A scheduled job sent again on request is a manual run from then on, also when the two
// files that describe it were not saved together.
func TestJobSentAgainTakesTheNewRunType(t *testing.T) {
	const jobID = "vacuum-scheduled-1-0"
	now := time.Now().UTC()
	older := TrackedJob{JobID: jobID, JobType: runTypeTestJobType, RunType: RunTypeScheduled, RequestID: "r1", WorkerID: "worker-a",
		State: "job_state_running", Attempt: 1, UpdatedAt: timeToPtr(now.Add(-time.Minute))}

	for _, state := range []string{"job_state_running", StateSucceeded} {
		t.Run("restart, newer attempt "+state, func(t *testing.T) {
			dataDir := t.TempDir()
			store, err := NewConfigStore(dataDir)
			require.NoError(t, err)
			newer := older
			newer.RunType, newer.RequestID, newer.State, newer.Attempt, newer.UpdatedAt = RunTypeManual, "r2", state, 2, timeToPtr(now)
			require.NoError(t, store.SaveTrackedJobs([]TrackedJob{older}))
			require.NoError(t, store.SaveJobDetail(newer))

			p, err := New(Options{DataDir: dataDir})
			require.NoError(t, err)
			defer p.Shutdown()
			tracked, ok := p.GetTrackedJob(jobID)
			require.True(t, ok)
			require.Equal(t, "r2", tracked.RequestID)
			require.Equal(t, RunTypeManual, tracked.RunType)
		})
	}

	t.Run("detail still holds the older attempt", func(t *testing.T) {
		p, err := New(Options{DataDir: t.TempDir()})
		require.NoError(t, err)
		defer p.Shutdown()
		p.trackExecutionStart("r2", "worker-a", &plugin_pb.JobSpec{JobId: jobID, JobType: runTypeTestJobType}, RunTypeManual, 2)
		require.NoError(t, p.store.SaveJobDetail(older))
		p.handleJobCompleted(&plugin_pb.JobCompleted{RequestId: "r2", JobId: jobID, JobType: runTypeTestJobType, Success: true}, nil)
		stored, err := p.store.LoadJobDetail(jobID)
		require.NoError(t, err)
		require.Equal(t, "r2", stored.RequestID)
		require.Equal(t, RunTypeManual, stored.RunType)
	})
}
