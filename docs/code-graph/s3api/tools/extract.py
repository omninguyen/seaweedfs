import sys, json, importlib.metadata
from pathlib import Path
import graphify
# data.json was extracted with this graphify release. Later releases extract
# more edges from the same code (file-level type references from 0.9.101, Go
# dispatch edges from 0.9.102), so another release would change the graph
# without any change to the code.
GRAPHIFY_VERSION = '0.9.100'
if importlib.metadata.version('graphifyy') != GRAPHIFY_VERSION:
    sys.exit(f'extract.py needs graphifyy {GRAPHIFY_VERSION}: pip install graphifyy=={GRAPHIFY_VERSION}')
REPO = Path('/home/user/seaweedfs')
S3 = REPO / 'weed/s3api'
NEIGH = ['s3err','s3_constants','policy_engine','s3lifecycle','lifecycle_xml','s3bucket','cors','s3lifecycle/scheduler','s3_objectlock','policy','s3notification',
         # S3 Tables row ingestion's own packages (#13698): one node each
         's3tables/rowchannel','s3tables/rowingest',
         # the SSE code moved out of weed/s3api and the wire format of the mount's
         # SSE-S3 writes (#14097, #13942): one node each
         's3_sse','mount_write']
# Satellite packages graphed file by file (the S3 Tables catalog, lane 20, and
# lanes 8-10). s3tables/s3tablestest is test support and stays out: only the
# package's top-level files are globbed.
FILE_PKGS = ['s3tables', 'iceberg', 'lance', 's3vectors']
# The Iceberg maintenance worker (lane 11), graphed file by file. Its testdata/
# holds no Go and is not globbed; testing_api.go is excluded below.
WORKER_FILE_DIRS = [REPO / 'weed/worker/tasks/iceberg']
# The filer the gateway stores everything in (lanes 12-19): the filer package's
# top-level files, its empty-folder cleaner, the hand-written filer_pb client
# code and the filer's gRPC server files (its handlers, the token scope it
# enforces on them since #12904, and since #13011/#13107 its peer
# authentication and request metrics) are graphed file by file; abstract_sql and
# the code generated from filer.proto are collapsed by arrange.py.
FILER_FILE_DIRS = [REPO / 'weed/filer', REPO / 'weed/filer/empty_folder_cleanup', REPO / 'weed/pb/filer_pb']
FILER_COLLAPSED = [REPO / 'weed/filer/abstract_sql']
# What the filer's write routing and the gateway's locks stand on (lane 21): the
# cluster membership and lock ring, the distributed lock manager and the POSIX
# lock table; and the ring of buffers behind the filer's metadata log (lane 17).
CLUSTER_FILE_DIRS = [REPO / 'weed/cluster', REPO / 'weed/cluster/lock_manager',
                     REPO / 'weed/filer/posixlock', REPO / 'weed/util/log_buffer']
# IAM behind the gateway's auth lane (lane 22): the advanced IAM manager, STS,
# its policy engine, the shared IAM vocabulary, and the credential manager with
# its propagating store. The identity providers and the generic cache are
# collapsed by arrange.py; the credential store backends stay out.
IAM_FILE_DIRS = [REPO / 'weed/iam', REPO / 'weed/iam/integration', REPO / 'weed/iam/sts',
                 REPO / 'weed/iam/policy', REPO / 'weed/iam/utils', REPO / 'weed/credential']
IAM_COLLAPSED = [REPO / 'weed/iam/providers', REPO / 'weed/iam/oidc', REPO / 'weed/iam/ldap',
                 REPO / 'weed/iam/util']
# What schedules and runs the worker jobs (lane 23): the admin server's plugin
# system, the runtime of a plugin worker with the package that links every job
# in, the code generated from plugin.proto (one node), and the weed worker
# command.
COORDINATION_FILE_DIRS = [REPO / 'weed/admin/plugin', REPO / 'weed/plugin/worker',
                          REPO / 'weed/plugin/worker/handlers', REPO / 'weed/pb/plugin_pb']
COORDINATION_FILES = [REPO / 'weed/command/worker.go', REPO / 'weed/command/worker_runtime.go']
FILER_SERVER_GLOBS = [(REPO / 'weed/server', 'filer_grpc_*.go'),
                      # buckets that one filer owns (lane 24, #14592 and later): what the
                      # gRPC handlers forward to, the copies and who takes over
                      (REPO / 'weed/server', 'filer_bucket_*.go')]
# the client side of the same: which filer a request goes to (#14593)
BUCKET_OWNER_FILES = [REPO / 'weed/pb/bucket_owner.go']
EXCLUDE = {'weed/s3api/kms_azure.go', 'weed/s3api/policy_engine/examples.go',
           # test-support hooks other packages' tests call; not production paths
           'weed/filer/filer_notify_read_testing.go', 'weed/filer/meta_aggregator_testing.go',
           'weed/filer/filer_hardlink_testing.go', 'weed/s3api/s3_sse/testing_hooks.go',
           # exported wrappers the test/s3tables integration tests call
           'weed/worker/tasks/iceberg/testing_api.go',
           # two lock names of the admin shell, and test doubles of the providers
           'weed/cluster/admin_locks.go', 'weed/iam/sts/test_utils.go',
           'weed/iam/oidc/mock_provider.go', 'weed/iam/ldap/mock_provider.go'}
def ok(p):
    rel = str(p.relative_to(REPO))
    return p.suffix == '.go' and not p.name.endswith('_test.go') and rel not in EXCLUDE
seeds = sorted(p for p in S3.glob('*.go') if ok(p))
neigh = []
for d in NEIGH:
    neigh += sorted(p for p in (S3/d).glob('*.go') if ok(p))
for d in FILE_PKGS:
    seeds += sorted(p for p in (S3/d).glob('*.go') if ok(p))
for d in FILER_COLLAPSED + IAM_COLLAPSED:
    neigh += sorted(p for p in d.glob('*.go') if ok(p))
for d in WORKER_FILE_DIRS + FILER_FILE_DIRS + CLUSTER_FILE_DIRS + IAM_FILE_DIRS + COORDINATION_FILE_DIRS:
    seeds += sorted(p for p in d.glob('*.go') if ok(p))
seeds += [p for p in COORDINATION_FILES + BUCKET_OWNER_FILES if ok(p)]
for d, pattern in FILER_SERVER_GLOBS:
    seeds += sorted(p for p in d.glob(pattern) if ok(p))
print('seed files', len(seeds), 'neighbor files', len(neigh), file=sys.stderr)
res = graphify.extract(seeds + neigh, Path(sys.argv[1]), root=REPO)
json.dump(res, open(sys.argv[2], 'w'))
print({k: (len(v) if isinstance(v, (list, dict)) else v) for k, v in res.items()}, file=sys.stderr)
