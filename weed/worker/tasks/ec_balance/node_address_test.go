package ec_balance

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
)

// nodeNamings are the ways a volume server can be registered. Its id need not
// be an address, and its gRPC port need not be the HTTP port + 10000.
var nodeNamings = []struct {
	name string
	node func(i int, httpAddr string, grpcPort uint32) *master_pb.DataNodeInfo
}{
	{
		name: "default id and ports",
		node: func(_ int, httpAddr string, grpcPort uint32) *master_pb.DataNodeInfo {
			return &master_pb.DataNodeInfo{Id: httpAddr, Address: httpAddr, GrpcPort: grpcPort}
		},
	},
	{
		name: "master that reports no address",
		node: func(_ int, httpAddr string, _ uint32) *master_pb.DataNodeInfo {
			return &master_pb.DataNodeInfo{Id: httpAddr}
		},
	},
	{
		name: "custom id",
		node: func(i int, httpAddr string, grpcPort uint32) *master_pb.DataNodeInfo {
			return &master_pb.DataNodeInfo{Id: fmt.Sprintf("volume-%d", i), Address: httpAddr, GrpcPort: grpcPort}
		},
	},
	{
		name: "custom gRPC port",
		node: func(i int, _ string, grpcPort uint32) *master_pb.DataNodeInfo {
			httpAddr := fmt.Sprintf("127.0.0.1:%d", i+1)
			return &master_pb.DataNodeInfo{Id: httpAddr, Address: httpAddr, GrpcPort: grpcPort}
		},
	},
}

// startNamedServers starts one server per shard set, all in one rack, and the
// topology that reports them the way naming does.
func startNamedServers(t *testing.T, naming func(int, string, uint32) *master_pb.DataNodeInfo, held ...[]uint32) ([]*fakeEcVolumeServer, *topology.ActiveTopology) {
	t.Helper()
	var servers []*fakeEcVolumeServer
	var nodes []*master_pb.DataNodeInfo
	for i, shards := range held {
		server := startFakeEcVolumeServer(t, dedupTestVolumeID, shards...)
		_, port, err := net.SplitHostPort(server.grpcAddr)
		if err != nil {
			t.Fatalf("split %s: %v", server.grpcAddr, err)
		}
		grpcPort, err := strconv.Atoi(port)
		if err != nil {
			t.Fatalf("port %s: %v", port, err)
		}
		node := naming(i, fmt.Sprintf("127.0.0.1:%d", grpcPort-10000), uint32(grpcPort))
		disk := &master_pb.DiskInfo{MaxVolumeCount: 100}
		if len(shards) > 0 {
			disk.EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{
				Id: dedupTestVolumeID, Collection: dedupTestCollection, FileCount: 1, EncodeTsNs: 1,
				EcIndexBits: uint32(shardBitsOf(server, dedupTestVolumeID)),
			}}
		}
		node.DiskInfos = map[string]*master_pb.DiskInfo{"": disk}
		servers = append(servers, server)
		nodes = append(nodes, node)
	}
	at := topology.NewActiveTopology(0)
	if err := at.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "rack1", DataNodeInfos: nodes}},
	}}}); err != nil {
		t.Fatalf("UpdateTopology: %v", err)
	}
	return servers, at
}

// runDetectedJobs detects, then runs every job of the phase the way a worker
// receives it, and returns how many ran.
func runDetectedJobs(t *testing.T, at *topology.ActiveTopology, phase string) int {
	t.Helper()
	results, _, err := Detection(context.Background(), nil, &types.ClusterInfo{ActiveTopology: at}, NewDefaultConfig(), 0)
	if err != nil {
		t.Fatalf("Detection: %v", err)
	}
	ran := 0
	for _, result := range results {
		if !strings.Contains(result.Reason, " "+phase+":") {
			continue
		}
		proposal, err := buildECBalanceProposal(result)
		if err != nil {
			t.Fatalf("proposal for %q: %v", result.Reason, err)
		}
		params, err := decodeECBalanceTaskParams(&plugin_pb.JobSpec{JobId: result.TaskID, Parameters: proposal.Parameters})
		if err != nil {
			t.Fatalf("params for %q: %v", result.Reason, err)
		}
		task := NewECBalanceTask(result.TaskID, params.VolumeId, params.Collection, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err := task.Execute(context.Background(), params); err != nil {
			t.Fatalf("job %q: %v", result.Reason, err)
		}
		ran++
	}
	return ran
}

// A detected move reaches both of its servers, however they are registered.
func TestDetectedMoveReachesItsServers(t *testing.T) {
	all := []uint32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}
	for _, naming := range nodeNamings {
		t.Run(naming.name, func(t *testing.T) {
			servers, at := startNamedServers(t, naming.node, all, nil, nil, nil)
			moved := runDetectedJobs(t, at, "within_rack")
			if moved == 0 {
				t.Fatal("no move was detected for a volume held by one server")
			}
			if left := shardBitsOf(servers[0], dedupTestVolumeID).Count(); left != len(all)-moved {
				t.Errorf("the source holds %d shards after %d moves, want %d", left, moved, len(all)-moved)
			}
			// The target pulls the shard itself, so it needs the source's address too.
			for _, server := range servers {
				for _, source := range server.copySources {
					if dialed := pb.ServerAddress(source).ToGrpcAddress(); dialed != servers[0].grpcAddr {
						t.Errorf("a target was told to copy from %q (%s), want %s", source, dialed, servers[0].grpcAddr)
					}
				}
			}
			for _, shard := range all {
				holders := 0
				for _, server := range servers {
					if server.has(dedupTestVolumeID, shard) {
						holders++
					}
				}
				if holders != 1 {
					t.Errorf("shard %d is on %d servers, want 1", shard, holders)
				}
			}
		})
	}
}

// A detected dedup asks the server that keeps the shard before it deletes the
// other copy, however the two are registered.
func TestDetectedDedupReachesItsServers(t *testing.T) {
	for _, naming := range nodeNamings {
		t.Run(naming.name, func(t *testing.T) {
			servers, at := startNamedServers(t, naming.node, []uint32{0, 1, 2, 3}, []uint32{0, 4, 5, 6}, []uint32{7, 8, 9, 10}, []uint32{11, 12, 13})
			if ran := runDetectedJobs(t, at, "dedup"); ran != 1 {
				t.Fatalf("%d dedup jobs ran, want 1", ran)
			}
			if first, second := servers[0].has(dedupTestVolumeID, 0), servers[1].has(dedupTestVolumeID, 0); first == second {
				t.Errorf("shard 0 held by the first server: %v, by the second: %v, want exactly one", first, second)
			}
		})
	}
}
