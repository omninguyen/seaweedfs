package dash

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/admin/plugin"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// newRunTypeTestServer returns an admin server with a master and a worker, which proposes
// one piece of work for each job type and completes every job.
func newRunTypeTestServer(t *testing.T, jobTypes ...string) *AdminServer {
	t.Helper()
	p, err := plugin.New(plugin.Options{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(p.Shutdown)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	master_pb.RegisterSeaweedServer(server, &volumeAccessTestMaster{topology: volumeAccessTestTopology()})
	plugin_pb.RegisterPluginControlServiceServer(server, p)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	discovery := pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{
		"master": pb.NewServerAddress("127.0.0.1", 9333, listener.Addr().(*net.TCPAddr).Port),
	})
	masterClient := wdclient.NewMasterClient(dialOption, "", "admin", "", "", "", *discovery)
	go masterClient.KeepConnectedToMaster(t.Context())

	conn, err := grpc.NewClient(listener.Addr().String(), dialOption)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	stream, err := plugin_pb.NewPluginControlServiceClient(conn).WorkerStream(t.Context())
	require.NoError(t, err)

	hello := &plugin_pb.WorkerHello{WorkerId: "worker-a"}
	for _, jobType := range jobTypes {
		hello.Capabilities = append(hello.Capabilities, &plugin_pb.JobTypeCapability{
			JobType: jobType, CanDetect: true, CanExecute: true, MaxDetectionConcurrency: 1, MaxExecutionConcurrency: 1,
		})
	}
	require.NoError(t, stream.Send(&plugin_pb.WorkerToAdminMessage{WorkerId: "worker-a", Body: &plugin_pb.WorkerToAdminMessage_Hello{Hello: hello}}))
	go func() {
		for {
			request, err := stream.Recv()
			if err != nil {
				return
			}
			if detect := request.GetRunDetectionRequest(); detect != nil {
				stream.Send(&plugin_pb.WorkerToAdminMessage{WorkerId: "worker-a", Body: &plugin_pb.WorkerToAdminMessage_DetectionProposals{
					DetectionProposals: &plugin_pb.DetectionProposals{RequestId: request.RequestId, JobType: detect.JobType, Proposals: []*plugin_pb.JobProposal{
						{ProposalId: "p1", JobType: detect.JobType, DedupeKey: "k1"},
					}},
				}})
				stream.Send(&plugin_pb.WorkerToAdminMessage{WorkerId: "worker-a", Body: &plugin_pb.WorkerToAdminMessage_DetectionComplete{
					DetectionComplete: &plugin_pb.DetectionComplete{RequestId: request.RequestId, JobType: detect.JobType, Success: true, TotalProposals: 1},
				}})
			} else if execute := request.GetExecuteJobRequest(); execute != nil {
				stream.Send(&plugin_pb.WorkerToAdminMessage{WorkerId: "worker-a", Body: &plugin_pb.WorkerToAdminMessage_JobCompleted{
					JobCompleted: &plugin_pb.JobCompleted{RequestId: request.RequestId, JobId: execute.Job.JobId, JobType: execute.Job.JobType, Success: true},
				}})
			}
		}
	}()
	require.Eventually(t, func() bool { return len(p.ListWorkers()) == 1 }, 10*time.Second, 10*time.Millisecond)
	return &AdminServer{plugin: p, masterClient: masterClient, grpcDialOption: dialOption}
}

// The jobs a request to the admin server started are manual runs in what its API returns.
func TestPluginAPIReportsManualRuns(t *testing.T) {
	s := newRunTypeTestServer(t, "vacuum", "volume_balance", metadataIndexJobType)

	call := func(handler http.HandlerFunc, method, target, body string, vars map[string]string, out interface{}) {
		t.Helper()
		req := mux.SetURLVars(httptest.NewRequest(method, target, strings.NewReader(body)), vars)
		w := httptest.NewRecorder()
		handler(w, req)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), out))
	}
	var ignored map[string]interface{}
	call(s.RunPluginJobTypeAPI, http.MethodPost, "/run", `{}`, map[string]string{"jobType": "vacuum"}, &ignored)
	call(s.ExecutePluginJobAPI, http.MethodPost, "/jobs/execute",
		`{"job":{"job_id":"my-job","job_type":"volume_balance"}}`, nil, &ignored)
	require.True(t, s.dispatchMetadataIndexJob("bucket", "index", "key", "add"))

	for _, jobType := range []string{"vacuum", "volume_balance", metadataIndexJobType} {
		var history struct {
			Runs []map[string]interface{} `json:"successful_runs"`
		}
		require.Eventually(t, func() bool {
			call(s.GetPluginRunHistoryAPI, http.MethodGet, "/runs", "", map[string]string{"jobType": jobType}, &history)
			return len(history.Runs) == 1
		}, 10*time.Second, 10*time.Millisecond, jobType)
		require.Equal(t, "manual", history.Runs[0]["run_type"], jobType)

		var jobs []map[string]interface{}
		call(s.GetPluginJobsAPI, http.MethodGet, "/jobs?job_type="+jobType, "", nil, &jobs)
		require.Len(t, jobs, 1, jobType)
		require.Equal(t, "manual", jobs[0]["run_type"], jobType)

		var detail struct {
			Job       map[string]interface{} `json:"job"`
			RunRecord map[string]interface{} `json:"run_record"`
		}
		call(s.GetPluginJobDetailAPI, http.MethodGet, "/detail", "", map[string]string{"jobId": jobs[0]["job_id"].(string)}, &detail)
		require.Equal(t, "manual", detail.Job["run_type"], jobType)
		require.Equal(t, "manual", detail.RunRecord["run_type"], jobType)
	}
}
