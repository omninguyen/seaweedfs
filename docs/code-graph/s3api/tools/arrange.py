"""Structure only: aggregate graphify symbol edges to file level, collapse
neighbor subpackages, count degrees. Never reads or writes curation."""
import json, sys, collections
from pathlib import Path
raw = json.load(open(sys.argv[1]))
layers = json.load(open(sys.argv[2])) if len(sys.argv) > 3 else {}
out = sys.argv[-1]
CORE = 'weed/s3api/'
FILE_PKGS = ('s3tables/', 'iceberg/', 'lance/', 's3vectors/')     # graphed file by file
COLLAPSED_EXTRA = ('weed/filer/abstract_sql/',                 # outside s3api, one node each
                   'weed/iam/providers/', 'weed/iam/oidc/', 'weed/iam/ldap/', 'weed/iam/util/')
# The Iceberg maintenance worker, graphed one node per file (lane 11).
WORKER_FILE_DIRS = ('weed/worker/tasks/iceberg/',)
# Filer files graphed one node per file (lanes 12-19).
FILER_FILE_DIRS = ('weed/filer/', 'weed/filer/empty_folder_cleanup/', 'weed/pb/filer_pb/')
# Cluster, locks and the log buffer (lanes 21 and 17), and IAM (lane 22).
CLUSTER_FILE_DIRS = ('weed/cluster/', 'weed/cluster/lock_manager/', 'weed/filer/posixlock/', 'weed/util/log_buffer/')
IAM_FILE_DIRS = ('weed/iam/', 'weed/iam/integration/', 'weed/iam/sts/', 'weed/iam/policy/', 'weed/iam/utils/', 'weed/credential/')
# The worker coordination layer (lane 23), and the two files of its command.
COORDINATION_FILE_DIRS = ('weed/admin/plugin/', 'weed/plugin/worker/', 'weed/plugin/worker/handlers/')
COORDINATION_FILES = {'weed/command/worker.go', 'weed/command/worker_runtime.go'}
# The filer's gRPC server (lane 13), and the buckets that one filer owns (lane 24)
# with the client side of them.
FILER_SERVER_PREFIXES = ('weed/server/filer_grpc_', 'weed/server/filer_bucket_')
BUCKET_OWNER_FILES = {'weed/pb/bucket_owner.go'}
# Code generated from a .proto file: one node per file, named after its source.
GENERATED = {'weed/pb/filer_pb/filer.pb.go': 'weed/pb/filer.proto',
             'weed/pb/filer_pb/filer_grpc.pb.go': 'weed/pb/filer.proto',
             'weed/pb/filer_pb/filer_vtproto.pb.go': 'weed/pb/filer.proto',
             'weed/pb/plugin_pb/plugin.pb.go': 'weed/pb/plugin.proto',
             'weed/pb/plugin_pb/plugin_grpc.pb.go': 'weed/pb/plugin.proto'}
GENERATED_NODES = set(GENERATED.values())
def node_key(sf):
    if not sf: return None
    if sf in GENERATED: return GENERATED[sf]
    if sf in COORDINATION_FILES or sf in BUCKET_OWNER_FILES: return sf
    for d in FILER_FILE_DIRS + CLUSTER_FILE_DIRS + IAM_FILE_DIRS + COORDINATION_FILE_DIRS:
        if sf.startswith(d) and '/' not in sf[len(d):]: return sf
    if sf.startswith(FILER_SERVER_PREFIXES) and '/' not in sf[len('weed/server/'):]: return sf
    for d in WORKER_FILE_DIRS:
        if sf.startswith(d) and '/' not in sf[len(d):]: return sf
    for pkg in COLLAPSED_EXTRA:
        if sf.startswith(pkg) and '/' not in sf[len(pkg):]: return pkg
    if not sf.startswith(CORE): return None
    rest = sf[len(CORE):]
    if '/' not in rest: return sf                      # core file
    pkg = rest.rsplit('/', 1)[0]                       # e.g. s3lifecycle/scheduler
    if pkg + '/' in FILE_PKGS: return sf               # satellite file node
    return CORE + pkg + '/'
nodes = {n['id']: n for n in raw['nodes']}
# INFERRED calls that graphify resolved by name onto a method in another file,
# and that the code shows to be something else. (source file, caller, callee
# file, callee)
NAME_COLLISIONS = {
    # a func-typed parameter named write, not copyKeepAlive.write
    ('weed/s3api/s3tables/filer_ops.go', '.moveCatalogRecord()',
     'weed/s3api/s3api_object_handlers_copy_keepalive.go', '.write()'),
    ('weed/worker/tasks/iceberg/row_lineage.go', 'copyFileRows()',
     'weed/s3api/s3api_object_handlers_copy_keepalive.go', '.write()'),
    # a closure named load, local to checkClientEntry, not signedPayloadBody.load
    ('weed/server/filer_grpc_scope.go', '.checkClientEntry()',
     'weed/s3api/request_body.go', '.load()'),
    # func-typed parameters named write and store in the hard link wrapper
    # (#13006), not copyKeepAlive.write or persistedLogCache.store
    ('weed/filer/filerstore_hardlink.go', '.writeWithHardLink()',
     'weed/s3api/s3api_object_handlers_copy_keepalive.go', '.write()'),
    ('weed/filer/filerstore_hardlink.go', '.storeCountedName()',
     'weed/s3api/s3api_object_handlers_copy_keepalive.go', '.write()'),
    ('weed/filer/filerstore_hardlink.go', '.changeLinkRecord()',
     'weed/filer/persisted_log_cache.go', '.store()'),
    ('weed/filer/filerstore_hardlink.go', '.lockLinkRecord()',
     'weed/filer/persisted_log_cache.go', '.store()'),
    # local closures or func-typed parameters that share a method's name,
    # found at df59c81a by matching every INFERRED call against the caller's
    # own declarations; each was read in the caller
    ('weed/filer/filer_delete_entry.go', '.bucketCollection()',
     'weed/filer/filechunk_manifest.go', '.resolve()'),           # resolve :=
    ('weed/filer/filer_deletion_persist.go', '.writeDeletionLedger()',
     'weed/filer/meta_replay.go', '.flush()'),                    # flush :=
    ('weed/filer/persisted_log_cache.go', '.loadGuarded()',
     'weed/s3api/request_body.go', '.load()'),                    # parameter load
    ('weed/s3api/auth_signature_v4.go', '.verifyV4Signature()',
     'weed/s3api/request_body.go', '.verify()'),                  # verify :=
    ('weed/s3api/s3api_object_versioning.go', '.deleteSpecificObjectVersion()',
     'weed/filer/persisted_log_cache.go', '.lookup()'),           # lookup :=
    ('weed/s3api/s3api_object_versioning.go', 'lookupVersionsEntryWithRetry()',
     'weed/filer/persisted_log_cache.go', '.lookup()'),           # parameter lookup
    ('weed/server/filer_grpc_scope_retention.go', 'scopeRetainsData()',
     'weed/server/filer_grpc_scope.go', '.proven()'),             # parameter proven
    ('weed/server/filer_grpc_server_route.go', '.forwardToWriteOwner()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),  # parameter send
    ('weed/server/filer_grpc_server_sub_meta.go', '.sendLoop()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),  # send :=
    ('weed/server/filer_grpc_server_traverse_meta.go', '.TraverseBfsMetadata()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),  # send :=
    # found the same way at 960230f8
    ('weed/s3api/bucket_metadata.go', '.LoadBucketMetadataFromFiler()',
     'weed/s3api/s3api_bucket_config.go', '.loadBucketMetadataFromFiler()'),  # package func var
    ('weed/server/filer_grpc_server.go', '.updateEntry()',
     'weed/filer/filer.go', '.findEntry()'),                      # findEntry := fs.filer.FindEntry
    ('weed/worker/tasks/iceberg/topic_table_copy.go', '.copyTopicTable()',
     'weed/filer/filechunk_manifest.go', '.held()'),              # parameter held
    # found the same way at 0daa7558
    ('weed/filer/filerstore_wrapper.go', '.KvPut()',
     'weed/filer/filer_notify.go', '.done()'),                    # store, done := fsw.kvRequest (#13302)
    ('weed/filer/filerstore_wrapper.go', '.KvGet()',
     'weed/filer/filer_notify.go', '.done()'),                    # store, done := fsw.kvRequest
    ('weed/filer/filerstore_wrapper.go', '.KvBatchGet()',
     'weed/filer/filer_notify.go', '.done()'),                    # store, done := fsw.kvRequest
    ('weed/filer/filerstore_wrapper.go', '.KvDelete()',
     'weed/filer/filer_notify.go', '.done()'),                    # store, done := fsw.kvRequest
    ('weed/filer/filechunk_manifest.go', 'resolveOneChunkManifest()',
     'weed/s3api/s3notification/forwarder.go', '.fetch()'),       # fetch :=
    ('weed/filer/filechunk_manifest_cache.go', '.fetchOrLoad()',
     'weed/s3api/s3notification/forwarder.go', '.fetch()'),       # parameter fetch
    ('weed/s3api/s3api_object_handlers_copy_reassign.go', '.uploadCopiedChunk()',
     'weed/s3api/stats.go', '.upload()'),                         # parameter upload
    ('weed/server/filer_grpc_scope_retention.go', 'scopeRetainsData()',
     'weed/filer/reader_at.go', '.readHeld()'),                   # parameter readHeld
    ('weed/server/filer_grpc_server.go', '.updateEntry()',
     'weed/server/filer_grpc_scope_retention.go', '.read()'),     # read :=
    ('weed/server/filer_grpc_server_sub_meta.go', 'eachLogEntryFn()',
     'weed/s3api/s3notification/forwarder.go', '.skip()'),        # skip :=
    ('weed/server/filer_grpc_server_traverse_meta.go', 'traverseFromSnapshot()',
     'weed/s3api/s3notification/forwarder.go', '.start()'),       # start :=
    ('weed/worker/tasks/iceberg/topic_table_copy.go', 'deleteCoveredLogs()',
     'weed/filer/filechunk_manifest.go', '.held()'),              # parameter held
    # found at ee547ef3 by matching the caller's parameters too; both predate it
    ('weed/filer/filer_notify.go', '.ReadPersistedLogBuffer()',
     'weed/server/filer_grpc_server_sub_meta.go', 'eachLogEntryFn()'),  # parameter eachLogEntryFn
    ('weed/filer/filechunk_manifest.go', 'retriedStreamFetchChunkData()',
     'weed/filer/stream.go', 'refreshUrls()'),                    # parameter refreshUrls
    # a bare call onto a method: the caller never writes .name(, so the
    # callee is local
    ('weed/server/filer_grpc_server_batch_lookup.go', 'lookupDirectoryEntries()',
     'weed/filer/filer.go', '.findEntry()'),                      # parameter findEntry
    ('weed/server/filer_grpc_server_sub_meta.go', '.subscriptionContext()',
     'weed/s3api/s3notification/publisher.go', '.stop()'),        # stop := context.AfterFunc
    ('weed/worker/tasks/iceberg/topic_table_copy.go', '.copyPartition()',
     'weed/worker/tasks/iceberg/deletion_vector.go', '.read()'),  # read := GenMergedReadFunc
    ('weed/filer/filechunks_truncate.go', 'expandManifestAt()',
     'weed/filer/filechunk_manifest.go', '.resolve()'),           # parameter resolve
    # found at e7431c03 the same way
    ('weed/server/filer_grpc_server.go', '.createEntryInTransaction()',
     'weed/server/filer_grpc_server_rename.go', '.release()'),    # release :=
    # found at d88462624 the same way, with the callers of the row-ingest
    # methods (mutate, lookup, discard, flush, write, release) the new files add
    ('weed/s3api/s3api_tables_rows.go', '.rowsRoute()',
     'weed/s3api/s3api_object_handlers_copy_cleanup.go', '.release()'),  # release, errCode := limitBucket
    ('weed/s3api/s3tables/catalog_mutation.go', 'mutateCatalogEntry()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),     # parameter mutate
    ('weed/s3api/s3tables/filer_ops.go', '.deleteDirectoryIfMatches()',
     'weed/s3api/s3tables/catalog_mutation.go', '.release()'),     # release, err := nameTableLock
    ('weed/s3api/s3tables/filer_ops.go', '.moveCatalogRecord()',
     'weed/s3api/s3tables/catalog_mutation.go', '.write()'),       # parameter write
    ('weed/s3api/s3tables/filer_ops.go', '.mutateCatalogRecord()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),     # parameter mutate
    ('weed/s3api/s3tables/filer_ops.go', '.mutateEntryAsserting()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),     # parameter mutate
    ('weed/s3api/s3tables/filer_ops.go', '.mutateEntryExtended()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),     # parameter mutate
    ('weed/s3api/s3tables/filer_ops.go', '.updateExtendedAttribute()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),     # parameter mutate
    ('weed/s3api/s3tables/rowchannel/blobs.go', '.put()',
     'weed/worker/tasks/iceberg/row_ingest_handler.go', '.discard()'),  # discard := func
    ('weed/s3api/s3tables/rowchannel/blobs.go', '.writeFile()',
     'weed/worker/tasks/iceberg/row_ingest_handler.go', '.discard()'),  # chunks, discard, err :=
    ('weed/s3api/s3tables/rowchannel/enable.go', 'Enable()',
     'weed/s3api/s3tables/rowingest/avro_schema.go', '.lookup()'),  # lookup := func
    ('weed/server/filer_grpc_server_lock_write.go', '.underNamedLock()',
     'weed/s3api/s3notification/forwarder.go', '.forward()'),      # parameter forward
    ('weed/worker/tasks/iceberg/operations.go', '.commitWithOptions()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),     # parameter mutate
    ('weed/filer/filechunk_manifest.go', 'MaybeManifestize()',
     'weed/s3api/s3tables/rowchannel/blobs.go', 'deleteChunks()'),  # parameter deleteChunks
    ('weed/s3api/iceberg/manifest_repair.go', 'transcodeManifestAvro()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),     # parameter mutate
    ('weed/s3api/s3api_object_versioning.go', '.deleteSpecificObjectVersion()',
     'weed/s3api/s3tables/rowingest/avro_schema.go', '.lookup()'),  # lookup :=
    ('weed/s3api/s3api_object_versioning.go', 'lookupVersionsEntryWithRetry()',
     'weed/s3api/s3tables/rowingest/avro_schema.go', '.lookup()'),  # parameter lookup
    ('weed/s3api/s3vectors/handlers.go', '.mutateVectorPolicy()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),     # parameter mutate
    ('weed/worker/tasks/iceberg/compact_order.go', 'splitOrderedBin()',
     'weed/worker/tasks/iceberg/table_append_writer.go', '.flush()'),  # flush := func
    ('weed/worker/tasks/iceberg/deletion_vector.go', 'buildDeleteHeavyBins()',
     'weed/worker/tasks/iceberg/table_append_writer.go', '.flush()'),  # flush := func
    ('weed/worker/tasks/iceberg/row_lineage.go', 'copyFileRows()',
     'weed/worker/tasks/iceberg/row_ingest.go', '.write()'),       # parameter write
    # found at 197e3fb8 the same way
    ('weed/s3api/s3_sse/decrypt.go', 'decryptSSEChunks()',
     'weed/s3api/request_body.go', '.wrap()'),                     # parameter wrap
    ('weed/s3api/s3_sse/reader_at.go', '.cachedKey()',
     'weed/s3api/request_body.go', '.load()'),                     # parameter load
    ('weed/s3api/s3tables/handler_table.go', '.deleteTable()',
     'weed/s3api/s3tables/catalog_mutation.go', '.release()'),     # release := func
    ('weed/s3api/s3tables/rowchannel/mutate.go', '.mutateGroup()',
     'weed/s3api/s3notification/publisher.go', '.stop()'),         # stop := context.AfterFunc
    # found at faa35fbc8c: decode := filer.ListedEntryDecoder(ctx) in the three
    # SQL listings, and renderEach's parameter render
    ('weed/filer/abstract_sql/abstract_sql_store.go', '.ListDirectoryPrefixedEntries()',
     'weed/s3api/s3tables/rowingest/rowingest.go', '.decode()'),
    ('weed/filer/abstract_sql/abstract_sql_store_list_path.go', 'readPathListBatch()',
     'weed/s3api/s3tables/rowingest/rowingest.go', '.decode()'),
    ('weed/filer/abstract_sql/abstract_sql_store_list_recursive.go', '.ListRecursivePrefixedEntries()',
     'weed/s3api/s3tables/rowingest/rowingest.go', '.decode()'),
    ('weed/s3api/s3notification/webhook.go', 'renderEach()',
     'weed/s3api/iceberg/metadata_cache.go', '.render()'),
    # found at 0fcbbba85c by resolving every call edge with go/types; the last
    # one predates it
    ('weed/filer/filer.go', '.CreateEntry()',
     'weed/filer/posixlock/posixlock.go', '.insert()'),            # insert := func
    ('weed/filer/filer.go', '.ReplaceFileForRename()',
     'weed/filer/posixlock/posixlock.go', '.insert()'),            # insert := func
    ('weed/filer/posixlock/posixlock.go', '.remove()',
     'weed/s3api/s3notification/match.go', '.matches()'),          # parameter matches
    ('weed/s3api/s3tables/iceberg_schema.go', '.IcebergSchema()',
     'weed/s3api/s3tables/rowingest/schema.go', 'field'),          # field :=
    # found at 90c9e9f419 by reading every new pair in the caller
    ('weed/pb/filer_pb/filer_client_bfs.go', 'processOneDirectory()',
     'weed/s3api/s3api_object_handlers_list_prefetch.go', '.enqueue()'),  # parameter enqueue
    ('weed/s3api/policy_engine/conditions.go', 'MatchArn()',
     'weed/s3api/s3notification/match.go', '.matches()'),          # parameter matches
    # found with go/types when the worker coordination layer (lane 23) was added
    ('weed/admin/plugin/plugin.go', '.awaitDetectionOutcome()',
     'weed/filer/filerstore_hardlink.go', '.finish()'),            # finish := func
    ('weed/admin/plugin/plugin_scheduler.go', 'sortExecutorsByLoad()',
     'weed/s3api/request_body.go', '.load()'),                     # load := func
    # send := func in runOnce, a parameter named send in the others
    ('weed/plugin/worker/worker.go', '.runOnce()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),
    ('weed/plugin/worker/worker.go', '.handleAdminMessage()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),
    ('weed/plugin/worker/worker.go', '.handleSchemaRequest()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),
    ('weed/plugin/worker/worker.go', '.handleDetectionRequest()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),
    ('weed/plugin/worker/worker.go', '.handleExecuteRequest()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),
    ('weed/plugin/worker/worker.go', '.sendHeartbeat()',
     'weed/server/filer_grpc_server_sub_meta_scope.go', '.send()'),
    # matches is a parameter of matchesResourceV2, descends a field of listPrefetcher
    ('weed/s3api/auth_signature_v2.go', 'matchesResourceV2()',
     'weed/s3api/s3notification/match.go', '.matches()'),
    ('weed/s3api/s3api_object_handlers_list_prefetch.go', '.read()',
     'weed/s3api/s3api_object_versioning.go', '.descends()'),
    # func-typed parameters and local closures named update, apply, check, start,
    # stop or serve, not the methods of the bucket shard files (found at
    # 35ccd279 against go/types)
    ('weed/admin/plugin/plugin.go', '.updateRegistryFromSession()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/filer/filer_conf.go', 'UpdateFilerConf()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/iam/integration/iam_manager.go', '.UpdateRole()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/iam/integration/oidc_provider_store.go', '.UpdateProvider()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/iam/integration/role_store.go', '.UpdateRole()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/s3api/s3api_bucket_config.go', '.UpdateBucketMetadata()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/admin/plugin/plugin_monitor.go', '.persistJobDetailSnapshot()',
     'weed/server/filer_bucket_follow.go', '.apply()'),
    ('weed/server/filer_grpc_server_lock_write.go', '.underNamedLock()',
     'weed/server/filer_bucket_follow.go', '.apply()'),
    ('weed/server/filer_grpc_server_sub_meta.go', '.subscriptionContext()',
     'weed/server/filer_bucket_follow.go', '.stop()'),
    ('weed/server/filer_grpc_server_traverse_meta.go', 'traverseFromSnapshot()',
     'weed/server/filer_bucket_follow.go', '.start()'),
    ('weed/s3api/filer_util_tags.go', '.updateTags()',
     'weed/pb/bucket_owner.go', '.check()'),
    ('weed/s3api/s3api_object_retention.go', '.setObjectRetention()',
     'weed/pb/bucket_owner.go', '.check()'),
    ('weed/s3api/s3api_object_retention.go', '.setObjectLegalHold()',
     'weed/pb/bucket_owner.go', '.check()'),
    ('weed/s3api/s3notification/forwarder.go', '.lead()',
     'weed/pb/bucket_owner.go', '.check()'),
    ('weed/server/filer_grpc_server_rename.go', '.atomicRenameEntry()',
     'weed/pb/bucket_owner.go', '.check()'),
    ('weed/worker/tasks/iceberg/table_append_writer.go', '.commit()',
     'weed/pb/bucket_owner.go', '.check()'),
    ('weed/server/filer_bucket_forward.go', '.proxyToBucketOwner()',
     'weed/server/filer_bucket_handover.go', '.serve()'),
    # the method Filer.BucketLogStore of the same file, not the type
    ('weed/filer/filer_buckets.go', '.bucketLogHas()',
     'weed/filer/filerstore.go', 'BucketLogStore'),
    ('weed/filer/filer_buckets.go', '.followsBucketLog()',
     'weed/filer/filerstore.go', 'BucketLogStore'),
    # closures and func-typed parameters named end, lookup, publish and handOn,
    # found at 8abc24894 with go/types
    ('weed/s3api/s3api_handlers.go', '.Invoke()',
     'weed/filer/filerstore_requests.go', '.end()'),              # from silence.watch
    ('weed/s3api/s3api_handlers.go', '.NewStream()',
     'weed/filer/filerstore_requests.go', '.end()'),              # from silence.watch
    ('weed/s3api/s3api_bucket_policy_engine.go', 'inheritedSSE()',
     'weed/s3api/s3tables/rowingest/avro_schema.go', '.lookup()'),
    ('weed/s3api/s3api_internal_lifecycle.go', '.checkSoleSurvivorMarker()',
     'weed/s3api/s3tables/rowingest/avro_schema.go', '.lookup()'),  # lookup :=
    ('weed/s3api/s3api_object_handlers_extract.go', '.extractZipObject()',
     'weed/s3api/s3tables/rowchannel/admit.go', '.publish()'),    # publish :=
    ('weed/filer/meta_replay.go', '.replay()',
     'weed/filer/filerstore_hardlink.go', '.handOn()'),
    # closures and func-typed parameters, found at 6d3ffdcbf by comparing every
    # call with what the Go type checker resolves the name to
    ('weed/filer/filechunk_manifest.go', 'fetchWholeChunk()',
     'weed/s3api/s3notification/forwarder.go', '.fetch()'),
    ('weed/iam/policy/policy_engine.go', '.Evaluate()',
     'weed/worker/tasks/iceberg/detection.go', '.evaluate()'),
    ('weed/iam/policy/policy_engine.go', '.evaluatePrincipalValue()',
     'weed/s3api/s3notification/match.go', '.matches()'),
    ('weed/iam/policy/policy_engine.go', '.unmarshal()',
     'weed/s3api/s3tables/rowingest/rowingest.go', '.decode()'),
    ('weed/s3api/policy_engine/engine.go', '.evaluateStatement()',
     'weed/s3api/s3notification/match.go', '.matches()'),
    ('weed/s3api/policy_engine/types.go', '.EvaluateStatement()',
     'weed/s3api/s3notification/match.go', '.matches()'),
    ('weed/s3api/s3api_object_handlers_archive.go', '.indexArchive()',
     'weed/s3api/s3api_object_handlers_copy_cleanup.go', '.release()'),
    ('weed/s3api/s3api_object_handlers_archive.go', '.serveArchiveMember()',
     'weed/s3api/s3api_object_handlers_copy_cleanup.go', '.release()'),
    ('weed/s3api/s3api_object_handlers_archive.go', '.listInsideArchive()',
     'weed/s3api/s3tables/rowchannel/state.go', '.encode()'),
    ('weed/server/filer_grpc_server.go', '.applyDeleteEntry()',
     'weed/server/filer_grpc_server_rename.go', '.release()'),
    ('weed/worker/tasks/iceberg/compact.go', 'mergeParquetFilesSortedInto()',
     'weed/cluster/lock_ring_manager.go', '.emit()'),
    ('weed/worker/tasks/iceberg/spatial_spool.go', '.copyTo()',
     'weed/cluster/lock_ring_manager.go', '.emit()'),
    ('weed/worker/tasks/iceberg/spatial_spool.go', '.copyTo()',
     'weed/filer/filerstore_hardlink.go', '.finish()'),
    ('weed/worker/tasks/iceberg/spatial_spool.go', '.copyTo()',
     'weed/worker/tasks/iceberg/row_ingest.go', '.write()'),
    # found at 6d1da2b35 in the same way
    ('weed/filer/abstract_sql/abstract_sql_store.go', 'readListBatch()',
     'weed/s3api/s3tables/rowingest/rowingest.go', '.decode()'),
    ('weed/filer/read_write.go', 'UpdateInsideFiler()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/filer/remote_mapping.go', 'UpdateMountMappings()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/iam/policy/policy_engine.go', 'evaluateStrings()',
     'weed/s3api/s3notification/match.go', '.matches()'),
    ('weed/pb/filer_pb/filer_pb_helper.go', 'MutateEntry()',
     'weed/s3api/s3tables/rowchannel/mutate.go', '.mutate()'),
    ('weed/s3api/policy_engine/conditions.go', 'evaluateConditions()',
     'weed/worker/tasks/iceberg/detection.go', '.evaluate()'),
    ('weed/s3api/policy_engine/types.go', '.exceptedIn()',
     'weed/s3api/s3notification/match.go', '.matches()'),
    ('weed/s3api/policy_engine/types.go', '.namedIn()',
     'weed/s3api/s3notification/match.go', '.matches()'),
    ('weed/s3api/s3api_embedded_iam.go', '.ExecuteAction()',
     'weed/credential/credential_store.go', 'changeUser()'),
    ('weed/s3api/s3api_embedded_iam.go', '.ExecuteAction()',
     'weed/server/filer_bucket_shards.go', '.update()'),
    ('weed/s3api/s3api_object_handlers_rename.go', '.removeRenamedSource()',
     'weed/s3api/auth_revoked_requests.go', '.remove()'),
    ('weed/s3api/s3api_upload_conditions.go', 'addUploadConditions()',
     'weed/s3api/s3tables/rowingest/avro_schema.go', '.lookup()'),
    ('weed/s3api/s3tables/handler_rows.go', '.AuthorizeTableActions()',
     'weed/s3api/s3tables/permissions.go', 'absent()'),
    ('weed/s3api/s3tables/handler_view.go', '.handleDeleteView()',
     'weed/s3api/s3tables/catalog_mutation.go', '.release()'),
    ('weed/s3api/vended_record.go', 'newVendedRecordCheck()',
     'weed/s3api/s3api_handlers.go', '.withFilerClient()'),
    ('weed/server/filer_grpc_server.go', '.CreateEntry()',
     'weed/s3api/s3notification/publisher.go', '.answered()'),
    ('weed/server/filer_grpc_server.go', '.ObjectTransaction()',
     'weed/server/filer_grpc_server_rename.go', '.release()'),
    ('weed/server/filer_grpc_server.go', '.UpdateEntry()',
     'weed/s3api/s3notification/publisher.go', '.answered()'),
    ('weed/server/filer_grpc_server.go', '.UpdateEntry()',
     'weed/server/filer_bucket_follow.go', '.apply()'),
    ('weed/server/filer_grpc_server.go', '.applyCreateEntry()',
     'weed/server/filer_grpc_server_rename.go', '.release()'),
    ('weed/server/filer_grpc_server.go', '.checkMutationCondition()',
     'weed/server/filer_grpc_server_rename.go', '.release()'),
    ('weed/server/filer_grpc_server_route.go', '.createEntryOverLinkable()',
     'weed/s3api/s3notification/publisher.go', '.answered()'),
    ('weed/worker/tasks/iceberg/detection.go', 'compactionEligibility()',
     'weed/s3api/s3notification/webhook.go', 'refused()'),
    ('weed/worker/tasks/iceberg/filer_io.go', 'withParquetFooter()',
     'weed/server/filer_bucket_handover.go', '.use()'),
    ('weed/worker/tasks/iceberg/spatial_tiers.go', 'boxKeyRange()',
     'weed/filer/filerstore_requests.go', '.end()'),
    ('weed/worker/tasks/iceberg/spatial_tiers.go', 'pickTierSet()',
     'weed/server/filer_bucket_handover.go', '.enter()'),
}
# Types defined outside the graphed files. graphify pins such a type to the
# first input file that mentions it, so a reference to it would point at a file
# that does not define it. FilerServer is declared in weed/server/filer_server.go;
# it was pinned to filer_grpc_server.go, and to filer_grpc_scope.go once that
# file sorted first (#12904).
OUT_OF_SCOPE_TYPES = {'server_filerserver'}
# graphify lower-cases the ids of symbols, so two types of one package whose
# names differ only in case become one node. BucketMetadata
# (s3api_bucket_config.go) merges into BucketMetaData (bucket_metadata.go),
# which only its own file uses: every edge from it to another file, or to it
# from another file, belongs to the other type.
MERGED_BY_CASE = {'s3api_bucketmetadata'}
fmap = {nid: node_key(n.get('source_file')) for nid, n in nodes.items()}
agg = collections.defaultdict(lambda: {'w': 0, 'via': []})
dropped = collections.Counter()
for e in raw['edges']:
    s, t = fmap.get(e['source']), fmap.get(e['target'])
    if e['relation'] == 'contains' or e['relation'] == 'method':
        continue                                        # intra-file structure
    if e['source'] in OUT_OF_SCOPE_TYPES or e['target'] in OUT_OF_SCOPE_TYPES:
        dropped['out_of_scope_type'] += 1; continue
    if s is None or t is None:
        dropped['out_of_scope' if s else 'sourceless_src'] += 1; continue
    if s == t: continue
    if e['source'] in MERGED_BY_CASE or e['target'] in MERGED_BY_CASE:
        dropped['merged_by_case'] += 1; continue
    src, dst = nodes[e['source']], nodes[e['target']]
    if e['relation'] != 'references' and (src.get('source_file'), src.get('label'),
                                         dst.get('source_file'), dst.get('label')) in NAME_COLLISIONS:
        dropped['name_collision'] += 1; continue
    r = e['relation']
    # graphify resolves a Go package import to every file of that package. Into a
    # collapsed package node that is one edge; into a package graphed file by
    # file it is one edge per file, none of which says which file is used (the
    # calls/references edges do). Keep imports_from only into package nodes.
    if r == 'imports_from' and not t.endswith('/'):
        dropped['import_fanout_to_file'] += 1; continue
    a = agg[(s, t, r)]; a['w'] += 1
    if len(a['via']) < 4 and r != 'imports_from':
        a['via'].append(f"{nodes[e['source']]['label']} → {nodes[e['target']]['label']}")
files = sorted({k for k in fmap.values() if k})
edges = [{'s': s, 't': t, 'r': r, 'w': v['w'], 'via': v['via']} for (s, t, r), v in sorted(agg.items())]
deg_in = collections.Counter(); deg_out = collections.Counter()
for (s, t) in {(e['s'], e['t']) for e in edges}:
    deg_out[s] += 1; deg_in[t] += 1
symcount = collections.Counter(fmap[nid] for nid in nodes if fmap[nid])
out_nodes = []
for f in files:
    core = not f.endswith('/') and f not in GENERATED_NODES
    label = f[len(CORE):] if f.startswith(CORE) else f[len('weed/'):]
    if f in GENERATED_NODES: label += ' (generated Go)'
    out_nodes.append({'id': f, 'label': label, 'file': f, 'kind': 'file' if core else 'package',
                      'layer': layers.get(f), 'in': deg_in[f], 'out': deg_out[f], 'symbols': symcount[f]})
json.dump({'nodes': out_nodes, 'edges': edges}, open(out, 'w'), indent=1)
print('nodes', len(out_nodes), '(files', sum(n['kind']=='file' for n in out_nodes), 'pkgs', sum(n['kind']=='package' for n in out_nodes), ')',
      'edges', len(edges), 'pairs', len({(e['s'],e['t']) for e in edges}), file=sys.stderr)
print('by rel', collections.Counter(e['r'] for e in edges), file=sys.stderr)
print('dropped', dict(dropped), file=sys.stderr)
print('no-layer', [n['id'] for n in out_nodes if n['layer'] is None][:3], '...', sum(n['layer'] is None for n in out_nodes), file=sys.stderr)
zero_in = [n['id'] for n in out_nodes if n['in'] == 0]; print('in=0:', zero_in, file=sys.stderr)
