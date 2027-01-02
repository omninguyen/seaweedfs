# Storage Lens for S3 Tables

**Proposal for [SeaweedFS #13272](https://github.com/seaweedfs/seaweedfs/issues/13272).** An operator wants to find tables with many small files, see whether compaction helped and tell a quiet table from one the worker failed to read. Opening the dashboard during a slow scan must cost the same as opening it after a successful scan.

This document changes no runtime behavior. It targets the Go S3 gateway, Admin and plugin worker. The first release would support one home Region per deployment, account-scoped configurations and Iceberg tables. Collection is opt-in. With no enabled configuration a worker does no catalog traversal.

## Where the work belongs

| Approach | Cost and consequence |
| --- | --- |
| Read only the existing maintenance status and planning index in Admin | Least code. Misses tables with maintenance disabled. The [planning index](../../../worker/tasks/iceberg/planning_index.go) caches eligibility and counts writable data manifests. It cannot say how many live delete files there are. |
| Read only the current snapshot summary | [Admin table details](../../../admin/dash/s3tables_management.go) already reads totals without opening manifests. Writers may omit them. Totals alone cannot show the file size distribution or partition skew. |
| Walk manifests on each page load | Gives a fresh view if the scan completes. Cost grows with readers times manifests, a refresh competes with commits and there is no earlier sample for comparison. |
| Collect in a separate periodic job and persist observations | Adds a job and bounded storage. Readers pay for a page of results. Collection can lag, so every value needs a sample time and a state. |

Collect periodically and use the [snapshot summary](#snapshot-summary-fallback) when a full scan cannot finish within the limits or a manifest key is unavailable. Reuse the [catalog traversal](../../../worker/tasks/iceberg/detection.go) and manifest readers where possible. Keep discovery independent of maintenance eligibility, thresholds and whether a rewrite succeeds. A table that never gets compacted is one of the most important to observe.

```mermaid
flowchart LR
    sdk["SDK"] --> gateway["S3 gateway"]
    gateway --> configs[("Filer: configuration records")]
    configs --> worker["Plugin worker"]
    scheduler["Admin scheduler"] --> worker
    worker -->|reads| tables["Catalog and Iceberg metadata"]
    worker --> samples[("Filer: table history")]
    samples --> page["Admin table health page"]
    configs -->|select tables and metrics| page
    tables -->|bucket and table records| page
```

The four S3 Tables operations manage configurations only. Metrics are a separate Admin read model. A future exporter could consume the same observations without changing the configuration responses.

## Configuration contract

Pin fixtures to the [AWS S3 Tables Smithy model](https://github.com/aws/aws-sdk-go-v2/blob/dabcc4e24717a8c090e1eec592b8bd892c35c0c3/codegen/sdk-codegen/aws-models/s3tables.json) and [Go SDK v1.31.6](https://github.com/aws/aws-sdk-go-v2/tree/dabcc4e24717a8c090e1eec592b8bd892c35c0c3/service/s3tables). The request paths and successful response shapes follow that SDK. Limits explicitly called local are proposals.

| Operation | Signed REST request | HTTP 200 result |
| --- | --- | --- |
| `PutStorageLensConfiguration` | `PUT /storagelens/{storageLensId}` | `{"arn":"arn:aws:s3tables:us-east-1:111122223333:storage-lens/daily"}` |
| `GetStorageLensConfiguration` | `GET /storagelens/{storageLensId}` | `storageLensConfiguration` containing the stored settings and computed `storageLensArn` |
| `ListStorageLensConfigurations` | `GET /storagelens` with optional `nextToken` | `storageLensConfigurations` array of `id`, `homeRegion`, `storageLensArn` and `isEnabled`, plus `nextToken` only when more remain |
| `DeleteStorageLensConfiguration` | `DELETE /storagelens/{storageLensId}` | Empty body |

Example PUT body for `/storagelens/daily`

```json
{
  "storageLensConfiguration": {
    "id": "daily",
    "isEnabled": true,
    "advancedMetricsCategories": ["StorageMetrics", "MaintenanceMetrics"],
    "include": {
      "tableBuckets": ["arn:aws:s3tables:us-east-1:111122223333:bucket/warehouse"]
    }
  },
  "tags": {"team": "analytics"}
}
```

Register the paths behind `isS3TablesSignedRequest` and `authenticateS3Tables` in [s3api_tables.go](../../s3api_tables.go). An S3 request for bucket `storagelens` must still reach S3. Normalize REST and any supported `X-Amz-Target` calls to one typed request in the [handler](../handler.go). Preserve the path ID separately from the body ID and reject conflicting sources. Verify the signed payload before rewriting it. Test both directions of the routing boundary as in [#12446](https://github.com/seaweedfs/seaweedfs/pull/12446).

### Validation and scope

- Require the object, matching IDs, an explicit boolean (including `false`) and a non-null category list. IDs are 1–64 ASCII letters, digits, hyphens, underscores or dots. Encode IDs as one safe storage component. Exercise dot segments through the actual router. Reject ambiguous paths, duplicate JSON keys, trailing data, unknown fields and oversized bodies before persistence. Use a local 128 KiB body cap including chunked requests.
- PUT replaces settings. Ignore the read-only `storageLensArn` field and generate the ARN using [buildARN](../utils.go) and `storage-lens/{id}`. Every configuration collects basic metrics. An empty `advancedMetricsCategories` array requests only those metrics, including delete and manifest file counts and maintenance settings. Reject repeats. Support `StorageMetrics` and `MaintenanceMetrics` for the subset below. Reject `ActivityMetrics`, `awsOrg` and `dataExport` with a specific bad-request message until implemented. Never acknowledge a destination that will receive nothing.
- Use the [S3 Tables handler's Region](../handler.go) for `homeRegion`, ARNs, selectors, storage keys and pagination across all four operations. The gateway leaves it at `us-east-1`. Verify SigV4 with the request's signing Region and accept any valid signing Region, as [S3 Tables does today](../../auth_signature_v4.go). The gateway's `-region` option does not call `SetRegion` on S3 Tables. Wiring it in would change existing bucket ARNs and requires a separate change.
- Default to all eligible buckets owned by the configuration owner in the home Region. Allow either `include` or `exclude`, with at least one nonempty list and up to 50 distinct entries per list. Validate the ARN partition, service, Region, owner and bucket name against the table bucket ARN rules. Reject foreign buckets and unsupported Regions. Within the owned set, include keeps matches and exclude drops matches. V1 accepts either Regions or table bucket ARNs in a selector. Combining both lists is outside this single-Region implementation.
- Top-level `tags` omitted preserves the old map, `{}` clears it and a supplied map replaces it. Reject null. Limit to 50 tags, key length 1–128 and value length 0–256. Keep them out of GET and LIST bodies.

### Ownership

Follow [table bucket creation](../handler_bucket_create.go). After authentication store `getAccountID(r)` as `OwnerAccountID` and `creatorIdentity(r)` as `OwnerIdentity` on the configuration. Preserve both on updates. The [handler](../handler.go) resolves claims, account, identity name and fallback. For a non-admin without an account, the handler skips the default admin account and can use the identity name. Accept the handler's fallback for an authenticated caller. Reject anonymous callers and empty principals.

Use the same principal in Lens ARNs as in bucket ARNs. Local names and issuer-scoped IDs can fall outside the AWS model's twelve-digit ARN pattern. In filer keys `{account}` is the lower-case hex encoding of the resolved principal's bytes. Configuration IDs are unique within the account and Region, even when several creators share that account. Filter LIST and authorize access to each configuration under the API rules below.

For bucket selection, compare the configuration with the [stored bucket record](../utils.go) during discovery, before publication and on Admin reads. Apply these rules in order.

1. Both `OwnerAccountID` values must be present. Report **Missing owner account** if either is empty. Skip a configuration with no account once, before traversing buckets.
2. Require exact account equality. Count **Account mismatch** for different values, including a [legacy OIDC subject](../handler_sts_legacy_owner_test.go) compared with its issuer-scoped principal. Never try to map one to the other.
3. Compare `OwnerIdentity` only when both records specify it. Count **Creator mismatch** if they differ. If either creator is absent, the matching account is sufficient.

A missing creator is normal for buckets predating [#15360](https://github.com/seaweedfs/seaweedfs/pull/15360), [claims-based identities](../handler.go) and buckets created through [weed shell](../../../shell/s3tables_helpers.go) or [Admin](../../../admin/dash/s3tables_management.go). Track exclusions per configuration separately from read errors. A mismatch for one configuration leaves other matches eligible.

This rule can select another creator's bucket in a shared account. V1 assumes that everyone with access to Admin is trusted to read cluster-wide results and coverage. This selection rule grants no API permissions. Before exposing Lens to tenants, enforce viewer-specific authorization for each bucket and its history, including coverage and aggregate counts.

### Authorization and errors

Use the [S3 Tables IAM integration](../iam.go) with `s3tables:<Operation>` on the derived configuration ARN, or `*` for LIST within the caller's account and Region. Require the corresponding Lens permission, respect explicit denies and session boundaries, and apply the bucket creator check when evaluating owner access. A table bucket policy or ownership of a bucket alone cannot authorize account-level configuration. Require `s3tables:TagResource` if tags are supplied and `s3tables:UntagResource` if any keys are removed. Evaluate conditions on existing and proposed tags from the same revision used for the write. Reauthorize after conflicts. Check access before revealing existence.

Reuse `SetErrorTypeHeader` and the existing JSON body with `__type` and `message`. AWS models both `AccessDeniedException` and `ForbiddenException` for all four operations. For an authorization denial, follow the [S3 Tables error mapping](../handler.go). Return HTTP 403 with `X-Amzn-ErrorType: ForbiddenException` for the SDK and keep `AccessDenied` in the body's `__type` field. Extend the mapping for missing Lens errors. Map invalid input or token to `BadRequestException` (400), missing GET or DELETE to `NotFoundException` (404), unresolved PUT contention to `ConflictException` (409), throttling to `TooManyRequestsException` (429) and unavailable storage to `InternalServerErrorException` (500). A failed read must never create a default configuration or yield an empty successful list.

## Durable state and concurrent gateways

Use a private, access-controlled filer subtree outside the bucket tree, for example `/etc/s3tables/storage-lens/v1`. Restrict direct filer and mount access to the service identities. Keep settings and observations out of table attributes, so a refresh cannot rewrite a table, advance its version or contend with a catalog commit.

| Relative key | Contents |
| --- | --- |
| `configs/{account}/{region}/{hex(id)}` | Schema version, owner principal and optional creator, canonical configuration, tags, random creation ID, fresh random revision per change and update time |
| `work/{account}/{region}` | Daily sweep ID, next due time, catalog and configuration cursors, optional table to scan first on resume, lease token, deadline, retry time, last error and bounded coverage counts by skip reason |
| `samples/{account}/{region}/{tableKey}` | Table binding, conditional write revision, bounded daily observations, last success per measurement and last attempt |

Encode the entire configuration record, including tags, creation ID and revision, in one nonempty extended attribute. Bound the encoded record as well as the request. The [filer precondition check](../../../server/filer_grpc_server.go) compares only the keys supplied in `expected_extended`. An empty map disables the check.

Route all mutations through the authoritative owner filer. The [filer protocol](../../../pb/filer.proto) provides exclusive create and expected extended attributes on update and delete. Require the same conditional semantics and a shared consistent metadata store on all participating gateways. Independently replicated clusters cannot offer this contract.

1. Read the current record from the authoritative store. Use `o_excl` for creation. For an existing entry, reject a missing, empty or invalid record. Authorize against the decoded record and always send the attribute's exact original bytes in `expected_extended` on update or delete. Every update writes the whole record with a fresh revision, including tag-only changes. A competing create forces a fresh read. On conflict retry at most three times within the request deadline. An operation that saw one creation must never mutate a replacement with the same name.
2. After an ambiguous write result read back the intended revision. After an ambiguous delete confirm absence. Never compensate by deleting a different revision. If a conflicting DELETE cannot complete safely, return a modeled 500 after bounded retries. Only PUT models a 409. Return an error if the outcome cannot be established. The SDK has no client revision precondition. Concurrent unconditional replacements can each succeed in serialization order.
3. GET and LIST use the shared store directly. After a successful PUT on gateway A, a subsequent read on B must see that version or a later change without waiting for a notification. Notifications may wake the collector. A periodic pass recovers missed notifications. No cache is required for v1.
4. Configurations select tables and metric groups. An edit, disable or delete changes selection and leaves table history intact. Recreating an ID gives the configuration a new creation ID. A table still selected elsewhere remains visible there. If the last match disappears, stop collecting it and hide it from Lens. Selecting the same registration again within retention reveals its dated history, with gaps for missed days. Expire samples by age even when no configuration remains enabled.

LIST orders IDs by byte value using lower-case hex keys. Inspect at most 100 entries per page and return only authorized configurations. Look ahead one entry for continuation. Resume after the last inspected ID, even when filtering produced an empty page. Return `[]` for an empty list. Use an opaque, authenticated continuation containing version, account, caller identity, home Region, last key and expiry, verified across gateways using a shared deployment key. Cap input at 2,048 characters. Reject invalid, expired and cross-scope tokens. Reauthorize every page. This is a moving listing. Inserts before the cursor may be missed until a new listing. Deleting the cursor entry must not skip its successor.

## Collection and recovery

Register `s3tables_storage_lens` as a separate Go plugin capability on the [Iceberg lane](../../../admin/plugin/scheduler_lane.go), following the [worker handler](../../../worker/tasks/iceberg/handler.go). Admin schedules work. Only a capable worker collects it. Once deployed, the configuration API works even while all workers are offline. Admin then shows **Waiting for collector** and the last observation time, if any.

### Table registration

Hash a length-prefixed encoding of `OwnerAccountID`, bucket name and creation time, catalog path and the table record's `CreatedAt` for `tableKey`. Encode both times in UTC at full stored precision. Exclude `OwnerIdentity` so recording a creator later preserves the series. Recheck selection independently on every read, even when the key is unchanged. Use the same binding for every table, including those with an ingest record. The [Iceberg worker](../../../worker/tasks/iceberg/operations.go) uses this instant to recognize a registration. During [compaction](../../../worker/tasks/iceberg/compact.go), the [metadata writer](../../../worker/tasks/iceberg/filer_io.go) preserves this field. That commit can cause [`settleIngestState`](../catalog_mutation.go) to assign the first incarnation. Both sides of the compaction must stay in the same series.

A rename changes the path. Re-registering after a drop normally changes `CreatedAt`, even if the client reuses the Iceberg UUID and snapshot ID. An exact creation-time collision at the same path cannot be distinguished by this key. If the time is missing, zero or invalid, report the reason in scan coverage and skip the sample. Collection never creates or changes ingest state.

### Cadence and capacity

Start one sweep per account and Region each UTC day. Stagger the first start across accounts. An unfinished sweep stays due after each checkpoint, even across midnight. Resume from the saved cursor before starting another sweep. Once complete, wait until the next daily start unless a selection change or retry becomes due.

Set `DetectionIntervalSeconds` to 60. The [Admin scheduler](../../../admin/plugin/plugin_scheduler.go) measures this from detection start and wakes the Iceberg lane when the current iteration finishes. With one account and a free worker the next slice can start at the later of completion and the next detection time. A 120-second iteration can therefore run again immediately. A 20-second iteration waits about 40 seconds. Other accounts, worker contention and retries can increase the gap.

For one account, estimate daily capacity as `floor(86400 / max(60, iterationSeconds)) × tablesCompletedPerIteration`. Include detection, traversal, publication and checkpoint time in the iteration. At 120 seconds per iteration there are 720 opportunities per day. Completing 100 tables each time gives 72,000 tables a day. Completing three slow tables each time gives 2,160. These are sizing examples. Report actual throughput, unfinished work and the age of the oldest unvisited table.

### One pass

1. Discover enabled configurations in bounded pages. Detect and Execute both check for enabled configurations before catalog traversal. Revisit selection changes on the next detection.
2. Acquire the account and Region work lease by conditional update with a unique token. All dispatches, including manual runs, use this one lease. Renew and checkpoint only while the token matches and the lease is live. On renewal failure cancel work and stop publishing. Save the cursor and release the lease together at a slice boundary. Rotate across due accounts. Advance past a table only after recording its result or a durable retry.
3. Visit each bucket once per sweep. Compare stored owners and apply each enabled selector. Take the union of requested metric groups for matches, including basic metrics. Page through configurations, retaining one matching creation ID and revision per group as evidence of selection. Checkpoint partial evaluation before yielding. An incomplete listing cannot establish the union. Back off on read errors. Skip unmatched buckets. Revalidate the saved matches when resuming a slice so a disabled configuration cannot keep a scan running.
4. Page through namespaces and tables with exclusive cursors. Exclude views, Lance, vectors and non-table entries using catalog markers. Revisit new entries behind the cursor on the next sweep. Derive `tableKey` and read the sample once. Remember its revision and expected attributes or its absence. Honor a recorded final outcome for this sweep after a budget or key failure, including after a restart. Skip a completed point for today only if its binding, table version and requested groups still match. Extend today's point with additional groups only for the same metadata version and snapshot. On a version change resample the union together.
5. Read the current metadata and recorded maintenance status once for the union. Reuse complete file measurements only for the same registration, metadata location and version token, metadata digest, snapshot, manifest list identity and definition version. Recompute the small-file count if the resolved target changes. Refresh maintenance state and timestamps on every pass. Reuse requires immutable referenced files. Otherwise revalidate or rescan. Periodically force a full validation within budget.
6. On a cache miss, walk the current manifest list and manifests as described below. Enforce authorized table locations before opening references and decrypt each file before decoding it. Reject foreign roots and unverifiable references. Never fetch an arbitrary URL from metadata. Data file contents are unnecessary.
7. Recheck the live work lease, owner, registration, table pointer and selection for each group before publication. Drop unselected groups. Skip the write if none remain. Retry a changed table version within budget. Publish once with `o_excl` for an absent sample or `expected_extended` for the revision read in step 4. Assign a fresh revision. On conflict reread the winner and skip completed work or reschedule. Never retry an old result against a newer revision. Preserve previous successes with their original dates on failure.

There is no per-table lock or reservation write. The lease check and sample write touch different records. After a handoff a delayed write can still win if the sample is absent or unchanged. A successful intervening sample write invalidates its precondition. The successor rechecks the winning sample's binding and version before advancing. Readers recheck owner, registration and selection and mark earlier metadata versions stale.

The existing [maintenance status writer](../../../worker/tasks/iceberg/job_status.go) preserves operations omitted by a partial run. Read each operation's own time and status using the semantics of [GetTableMaintenanceJobStatus](../handler_maintenance.go). Keep the collector's errors separate from maintenance errors.

### Resource limits

Proposed initial limits for measurement, independent of the AWS API.

| Resource | Starting limit and behavior |
| --- | --- |
| Discovery | 100 entries per page, 10 pages per slice, then checkpoint and yield |
| Concurrency | One active slice per account and Region, two per worker sharing a 256 MiB memory budget for collection |
| Lease | 60 seconds on the work record, renewed every 20 seconds including during I/O. After a crash another worker can take over at expiry by conditional update. |
| Job | Set `JobTypeMaxRuntimeSeconds` to 30 for detection and starting jobs. Started jobs [can drain past that window](../../../admin/plugin/plugin_scheduler.go). Set `ExecutionTimeoutSeconds` to 120 and enforce a 120-second wall clock limit in the worker for every slice, including manual runs. Honor earlier cancellation and reserve the last 10 seconds for checkpoint and release. |
| Reads | One manifest at a time per slice. A table may use all remaining scan time. Release each manifest buffer before loading the next manifest. Track cumulative bytes for monitoring. |
| Transient failure | Retry a failing item after 1 minute, doubling to 1 hour with jitter. Persist the new due time before yielding. Apply a local delay if the checkpoint store itself fails. |
| History | One point per table per UTC day for 30 days, latest attempt separately. Cap each series at 128 KiB. Expire old points in bounded pages using conditional writes. |
| Retries | Up to 1,000 pending retries per account and Region at 2 KiB each, keyed by table, separate from the cursor. Recheck selection on retry. When full, pause at the checkpoint and report backpressure. |

The scan deadline is the slice deadline minus the 10-second reserve. Check it before starting a table, during size validation and between reads, blocks and entries. Pass a child context with this deadline to the scan. Keep the parent context for revalidation, publication and checkpointing. A table starting 40 seconds into a 120-second slice has up to 70 seconds to scan. If the scan window has closed before a table starts, leave it for the next slice.

If a scan times out after another table has already run in this slice, discard its partial counts and end the slice. Save the table binding in the work record and keep the cursor before that table. For a queued retry, keep the main cursor unchanged. Publish no sample or summary for this attempt. Keep the sweep due. In the next slice for this account and Region, recheck selection and registration and scan that table first, before other tables or queued retries. Skip a dropped or deselected registration. A restart must preserve this order.

If the first table in a slice times out, use the summary fallback. This applies both to a resumed table and to a table that started first on its original attempt. Once the result is durable, clear the saved binding and advance the cursor or remove the queued retry in the same checkpoint. Lease loss and external cancellation never count as a scan timeout.

### Bounded manifest reads

Apply the shared memory budget to each manifest list and manifest before loading its body. Follow the [worker's metadata size checks](../../../worker/tasks/iceberg/filer_io.go) with these rules.

1. Resolve the authorized reference with `lookupResolvedEntry`. Use the filer's logical size (`filer.FileSize` for chunked files, `RemoteSize` for remote-only objects). Reserve that space from the remaining worker budget before downloading. If it does not fit, skip the transfer. Inline content arrives with the lookup, so bound the RPC response and charge `len(entry.Content)` before decoding.
2. Pass the positive reserved limit to `cacheRemoteOnlyEntry` and check the returned entry again. A replacement can be larger than the object seen at lookup. A zero limit disables the [filer size check](../../../server/filer_grpc_server_remote.go). Reject invalid sizes and check for overflow before converting or allocating.
3. Use a context-aware read into the reserved buffer for chunks. The current `readEntryContent` calls `io.ReadAll` without a size bound. Detect both short reads and excess bytes. Release the input when its last reference is gone. Successive manifests can exceed the memory budget in total.

The [worker metadata loader](https://github.com/seaweedfs/seaweedfs/blob/09452f713e5a2613244ee4cbd1b449806326ace1/weed/worker/tasks/iceberg/filer_io.go#L180-L215) decrypts table metadata files since [#15785](https://github.com/seaweedfs/seaweedfs/pull/15785). Its `readEntryContent` helper returns manifest lists and manifests as stored. For Lens, pass each file's bytes and filer entry through [`repl_util.DecryptContent`](https://github.com/seaweedfs/seaweedfs/blob/c57966680afc28782faf970ecb497c9647a7bf48/weed/replication/repl_util/sse_reader.go#L31-L44) before parsing, including inline content. Use the scan context for KMS calls. Reserve space for ciphertext, the additional plaintext buffer and temporary allocations while they coexist, including buffer growth during decryption. If the reservation fails, stop before decrypting and report a memory limit.

Workers need access to the same SSE keys as the gateway. [Key initialization](../../../replication/repl_util/sse_init.go) reads the SSE-S3 key from the filer. For SSE-KMS configure the same key access through `security.toml` (`[kms]`) or `WEED_KMS_*`. A worker has no customer key for SSE-C. If a key is unavailable, report **Encrypted, key not available**. If the table metadata file itself cannot be decrypted, record the failed attempt without summary values. A deadline during key lookup follows the scan deadline rule.

Use one [`s3tables.ManifestReader`](https://github.com/seaweedfs/seaweedfs/blob/a344a3ef0f9e1f09b9e4e2160d73c1c16a028e3b/weed/s3api/s3tables/iceberg_manifest_size.go) per table scan as introduced in [#15663](https://github.com/seaweedfs/seaweedfs/pull/15663). Read the current snapshot's list through its `ReadManifestList` method and reuse that reader for all distinct manifests. Its checks limit individual records, each file and the cumulative decoded estimate across the list and manifests. Creating a reader for each file would lose the cumulative limit.

Keep the reader's normal expansion limits. The separate 256 MiB collection budget covers memory held concurrently. For example, the [`wideManifest` fixture](../iceberg_manifest_size_test.go) with 18,000 files and 50 columns occupies about 7.8 MiB encoded and yields a full-decode estimate of 258.5 MiB. Applying the collection budget to that estimate would reject a manifest that fits when streamed.

Use [`ManifestReader.VisitFiles`](https://github.com/seaweedfs/seaweedfs/blob/0e93c3086237cc3dd791480a96367280e0dca3bc/weed/s3api/s3tables/iceberg_manifest.go#L92-L126) from [#15936](https://github.com/seaweedfs/seaweedfs/pull/15936) on the shared reader, one manifest at a time. Its callback receives `ManifestFileInfo` with `Status`, `Content`, `Path` and `Size`, including entries marked DELETED. Count only ADDED and EXISTING files. A later decode or close can fail after callbacks have run. Keep counts private until the walk succeeds and discard partial results on error.

The current callback omits partition values and cannot signal an early stop. For Lens, factor the checked entry loop into a shared helper that propagates cancellation and budget errors and closes the reader on every exit. Preserve the existing `VisitFiles` signature for [snapshot expiry and orphan cleanup](https://github.com/seaweedfs/seaweedfs/blob/0e93c3086237cc3dd791480a96367280e0dca3bc/weed/worker/tasks/iceberg/operations.go#L292-L345). When skew is requested, normalize each live data file's `Partition()` values by spec, field ID and type in the same pass using the [conversion in `ReadManifest`](../iceberg_manifest.go). Retain only the typed partition keys and byte totals. An unresolved spec makes skew unavailable.

Deduplicate live files across the snapshot by the first 16 bytes of SHA-256 over each resolved path. Store fixed-size keys in a set and release the path strings. This accepts a negligible risk of merging distinct files on a hash collision. For Puffin containers, also retain the declared size by hash from the first reference to detect inconsistent sizes. Charge this extra map to the same budget. With Go 1.27 on amd64 a set of one million 16-byte keys retained about 36 MiB in a local test. This excludes map growth and auxiliary values.

Charge both slices against the same 256 MiB budget. Include the materialized [manifest list](../iceberg_manifest_list.go), reader state, decompression and decoder buffers, the current entry including statistics, the hash set and the partition map. Estimate the largest block and record during Avro validation. Reserve capacity before growing a set or map, including temporary storage during growth. Use bounded batches so growth cannot exceed the reservation. Release all reservations on exit.

If only the partition map cannot grow, release it, mark skew unavailable with **Partition memory limit** and finish all other measurements. Reclaim optional partition state before refusing a required allocation.

### Snapshot summary fallback

Discard partial counts and use this fallback for any of the following outcomes.

- The manifest list, a manifest, decryption or decoder buffers, or the hash set cannot fit in memory. Record the limiting resource, such as **Manifest too large** or **File set limit**.
- The worker cannot decrypt the manifest list or a manifest because the key is unavailable. Record **Encrypted, key not available**.
- The first table scanned in the slice runs out of scan time. Record **Scan deadline**. Defer later tables as described under [Resource limits](#resource-limits).

Use only the current snapshot's summary from validated metadata for this table version. Without it, record the reason and leave summary fields unavailable. [Admin](../../../admin/dash/s3tables_management.go) can fall back to the newest snapshot by timestamp. Lens requires a matching snapshot ID. Publish available nonnegative 64-bit totals under **Snapshot summary** with the snapshot ID, sample time and reason. Keep the last complete manifest measurement separately dated.

For basic metrics use `total-data-files` and `total-delete-files` as reported file counts. Keep the distinct manifest count if the current manifest list was read completely. Maintenance settings come from the catalog independently of the walk. For StorageMetrics report `total-files-size` as **Total file bytes**. The [maintenance writer](../../../worker/tasks/iceberg/snapshot_summary.go) includes delete files in this size and can omit totals missing from the parent. Summary values can count several references to one Puffin file. Keep them separate from path-deduplicated measurements. Leave missing, malformed, negative or overflowing fields unavailable. These totals cannot supply data-only bytes, delete breakdowns, the small-file ratio or partition skew. Keep independently completed metadata and status fields. Record the outcome even when no summary is available.

After the normal publication checks, persist the fallback reason and sweep ID with the attempt before moving the cursor. Retry the walk on the next daily sweep. Do not enqueue a transient retry or reuse summary totals as a complete manifest scan. Retry unavailable skew on the next daily sweep even if other file totals are cached. Corrupt input and ordinary filer permission errors remain read failures. Lease loss or external cancellation stops publication.

## What an observation means

These are **SeaweedFS measurements**. They describe the current Iceberg snapshot at a point in time. They do not measure physical replicas, EC shards, bytes retained solely by older snapshots, orphan files, S3 request traffic or AWS billable storage. Do not sum across overlapping configurations.

Store the table binding, metadata version, snapshot ID, observation time, worker, definition version and units with each point. Record the requested groups and each value's source and state. Distinguish complete manifest measurements, writer-reported summary totals, catalog metadata and maintenance status. Show unavailable and not applicable with reasons. Display rounded ratios from their stored numerators and denominators. Never extrapolate from a partial walk.

| Group | Measurement and rule |
| --- | --- |
| Basic | Count distinct live data files and sum their declared `file_size_in_bytes`. The size on the page is labeled **Current data bytes**. Use checked 64-bit counters and preserve integer precision through the Admin JSON and JavaScript boundary. A valid newly created table with no snapshot has zero live files. |
| Basic | Count distinct live delete file paths across position and equality deletes. Count distinct manifest paths referenced by the current snapshot. Report effective maintenance settings per operation. |
| StorageMetrics | Break down delete files by kind and sum their bytes separately. Sum data and delete bytes only when both are known. |
| StorageMetrics | Small-file ratio = number of live data files strictly smaller than the table's effective compaction target divided by all live data files. A file exactly at target is excluded from the numerator. An empty denominator is not applicable. |
| StorageMetrics | Group live data file bytes by partition spec ID and typed partition tuple using partition field IDs. Exclude delete files. Per spec report nonempty partition count, smallest, largest and skew (largest divided by mean data file bytes). Skew is not applicable for unpartitioned tables or a zero mean. |
| StorageMetrics | Count retained snapshots in current metadata and track changes in snapshot and manifest counts. Growth is the signed difference between consecutive complete observations of that series. Include elapsed time. The first point has no growth figure. For example, three retained snapshots and five manifests followed by one snapshot and four manifests give deltas of −2 and −1. |
| MaintenanceMetrics | Show the last recorded time and result per operation. Preserve `Disabled`, `Not_Yet_Run`, `Successful` and `Failed`. A missing or unreadable status record cannot establish success. No claim about historical operations that were never recorded. |

For [deletion vectors sharing a Puffin file](../../../worker/tasks/iceberg/deletion_vector_test.go), count the resolved container path once as a position delete file and add its full `file_size_in_bytes` once while any vector is live. Offsets and lengths identify individual vectors. Two live vectors at different offsets in one 4 MiB file contribute one delete file and 4 MiB. Removing one leaves both totals unchanged. Removing the last drops both to zero. Conflicting sizes for one path invalidate its byte total.

Count ADDED and EXISTING entries, skip DELETED. Count a repeated immutable manifest once. Use the same resolved path hash across all manifests in the snapshot. Negative sizes, unknown content types and arithmetic overflow invalidate affected values. Never put raw partition values, credentials or object paths in dashboard error messages or metric labels.

### Compaction target

Pass the relevant `iceberg_maintenance` worker settings to the Lens job through [Admin's job configuration](../../../admin/plugin/plugin.go). Use the [worker defaults](../../../worker/tasks/iceberg/config.go) for unset settings, including 256 MiB for data files. Apply [`resolveTableConfig`](../../../worker/tasks/iceberg/table_config.go) with the table properties and enabled maintenance settings. By default `write.target-file-size-bytes` takes precedence over `targetFileSizeMB`. Clearing `table_properties_override` reverses that precedence. Resolve the rewrite plan and call [`compactionTargetSizeForPlan`](../../../worker/tasks/iceberg/sort_strategy.go) so the sort input cap applies to sorted and spatial plans.

Store and display the resolved target in bytes with each ratio. If settings cannot be read or the plan cannot be resolved, mark the ratio unavailable. A target change invalidates the cached numerator even for an unchanged snapshot. Flag the change when comparing points. A small file alone does not establish that [compaction](../../../worker/tasks/iceberg/compact.go) will select it.

### A small acceptance fixture

Enable `StorageMetrics` for a legacy table without an ingest attribute. Use bin packing with a 256 MiB target and `min_input_files` set to 2. Data sizes below are MiB. Sample each step on a different UTC day under the same `tableKey`.

| Step | Live data | Live deletes | Expected result |
| --- | --- | --- | --- |
| Initial | Partition A has 64, 192 and B has 512 | Two position deletes of 1 each against B | 3 files, 768 MiB, small ratio 2/3, data skew 512/384, total 770 MiB |
| First compaction in A | A has 256 and B has 512 | Unchanged | 2 files, 768 MiB, small ratio 0/2, total 770 MiB. The new incarnation leaves the initial point visible. |
| Rewrite deletes in B | Unchanged | Replace both by one of 1 | One live delete, total 769 MiB. Data skew remains 512/384. |
| Expire two older snapshots | Unchanged | Unchanged | Retained snapshot count falls by two. Current data and delete totals stay unchanged. |
| Raise the effective target to 512 MiB | Unchanged | Unchanged | Same snapshot, small ratio 1/2. The 512 MiB file is exactly at target. |

Use deterministic file metadata for this arithmetic fixture. Real Parquet compaction changes encoded sizes. In integration tests obtain the expected live sets from an independent Iceberg reader and compare the actual sizes rather than assuming byte conservation.

## Admin and rollout

Add a paged health view and a section in [table details](../../../admin/view/app/iceberg_table_details.templ). Reuse the sample time and worker presentation in [applyWorkerObservation](../../../admin/dash/s3tables_management.go). The existing [ObservationStore](../../../admin/plugin/observations.go) is a bounded in-memory latest-value cache. It cannot supply durable daily history.

Register the page and its read API alongside the [S3 Tables routes](../../../admin/handlers/admin_handlers.go). With login enabled, use the existing Admin session checks for both [`admin` and `readonly`](../../../admin/dash/credentials.go). Keep Lens out of the portal router. A portal session or Lens configuration permission alone grants no access to results or coverage. With login disabled, the page and API are public like the rest of Admin. Restrict network access to trusted operators in that mode.

For a selected configuration, read its current settings and a bounded page of account and Region samples with their catalog bindings. Show only currently owned, matching tables and the requested metric groups while enabled. A group missing on a given day stays unknown for that day. Count each table once in any combined view. Cap both inspected and returned rows, advancing the cursor even on an empty filtered page. Do not decode manifests, walk the warehouse, start a job or wait for a worker from this endpoint. Show last success, last attempt, age, stale or incomplete fields and a short reason. An unscanned table is unknown. Show coverage separately from counts and never infer that a partial list covers a whole account.

1. **Collection**. Deploy compatible filers, Admin scheduling and workers first. Verify worker access to the gateway's SSE keys and confirm discovery is idle with no enabled configuration. In an isolated test filer, create a bucket and table for the acceptance fixture. Have the test harness write an enabled `daily` record directly to `configs/{account}/{region}/{hex(id)}` using the configuration store's encoder and exclusive create. Omit the optional creator. Set the bucket's account ID, the home Region, the bucket selector, `StorageMetrics`, the current schema version and fresh creation and revision IDs. Advance the test clock by one UTC day per fixture step. Let discovery create the work and samples. Verify the expected points without a gateway and discard the test store.
2. **Configuration**. Then deploy the gateway routes, validation, IAM, durable operations and [tag handlers](../handler_policy.go) together with signed SDK tests. Direct Lens requests only to upgraded gateways during rollout. PUT can enable a configuration even with all workers offline. Show **Waiting for collector** until a worker can run. Start with one owner and check the cost of unchanged tables.
3. **Display**. Enable the Admin read path after authorization tests. Expose scan lag, files and bytes read, retries and budget exits with bounded labels. On rollback stop scheduling, let leases expire and disable routes on all gateways. Preserve stored settings. Refuse unknown record versions rather than rewriting them.

### Verification before release

The design can be checked independently of a running cluster. In a temporary Go module pin the SDK version above, use an in-memory HTTP transport and capture the REST requests. Send PUT with tags omitted, an empty map and a nonempty map. Confirm that the SDK preserves all three forms, an empty category array and explicit false. Return the 200 shapes above and check the decoded ARN, settings, summaries and empty DELETE result. Repeat all four calls with the 403 header and body described above and check for a typed `ForbiddenException`. This checks the wire contract only.

The implementation must pass the following checks.

- Exercise all four operations from a pinned SDK against two gateways and a shared filer, including restarts, empty pages, false, missing versus empty tags, ID mismatch, inaccessible configurations, tag permission changes, session restrictions and an ordinary S3 bucket named `storagelens`. Check typed SDK errors and exact response shapes. Follow the [routing tests](../../s3api_tables_routing_test.go) and [maintenance bindings](../../s3api_tables_maintenance_rest_test.go).
- Set the gateway's `-region` to `eu-west-1`. Sign PUT, GET, LIST and DELETE for different Regions. Verify GET sees the configuration created by PUT, all ARNs and `homeRegion` use `us-east-1` and DELETE removes that configuration. With enough entries for two pages, change the signing Region between LIST calls and reuse the continuation token. Reject a selector for another Region and an invalid signature. Check that each denied Lens action returns HTTP 403, the SDK raises `ForbiddenException` and the JSON body retains `AccessDenied`.
- Check ARN round trips and LIST isolation independently of bucket selection. With the gateway offline, match equal accounts with matching creators, either creator missing and both missing. Include shell, Admin and issuer-scoped OIDC buckets. Verify separate coverage reasons for empty accounts, mismatched accounts (including a legacy subject) and different recorded creators.
- Exercise the page and read API as `admin` and `readonly`. With login enabled, deny anonymous and portal-only sessions, including direct requests for coverage. With login disabled, check the same public read behavior as the existing S3 Tables pages.
- Backfill a missing creator and verify the `tableKey` and history stay unchanged for a matching configuration. A conflicting creator hides that history from the affected view. Changing the account or recreating the bucket must yield a different key.
- With a controlled clock finish an iteration at 20 and 120 seconds. Check the next start at 60 and 120 seconds respectively. Block renewal, take over at expiry and race both first creation and replacement of the same day's point. Expect one sample write for a new day, no preliminary write and no sample write on replay of a complete point. Verify cancellation and cursor recovery.
- With an empty category array verify data, delete and manifest counts and maintenance settings in Admin. Check two live vectors in a shared Puffin file across manifests, removal of each vector and conflicting sizes. Vary delete bytes alone and check that data skew stays fixed.
- Inspect update and delete requests for the original record bytes in `expected_extended`, even with no tags. Pause after the read with a barrier. Race two writers, delete and recreate the same ID and lose a write response. Add the first tag concurrently with PUT and separately with DELETE. Both stale writes must fail their precondition and reauthorize on reread. Verify unrelated tags survive omitted tags, a stale delete cannot delete the replacement and unauthorized data never appears in a page or error.
- Pause a collector after it loads the manifest list. Commit, rename, revoke ownership, drop and re-register with the same UUID, disable the configuration or let a second worker take the lease. Verify the correct series is visible and a late attempt cannot replace a newer point. Restart after a sample write and before the cursor update.
- Scan an unchanged legacy table on two days. Expect two points, zero growth and no catalog mutation. Run the first compaction and separately enable ingestion. Verify the original series survives both. Replace the table within the same second at a different nanosecond and verify the replacement inherits no points. Check missing, zero and invalid creation times.
- Select one table through two configurations requesting different groups. Assert one manifest walk and one daily point with the union, then verify each view filters its fields. Change scope, disable and delete one configuration during collection. The other keeps its history. Remove the last match, verify collection and display stop, then reselect within retention and check the gap. Test expiry with all configurations disabled.
- Exercise property and maintenance overrides, disabled settings, the sort cap, a target change without a snapshot change and sizes one byte below, at and above target. Repeat the fixture with a forced budget exit. For the initial snapshot expect three data files and 770 MiB of total file bytes from the summary, with data-only bytes and the ratio unavailable. Ignore a newer noncurrent snapshot and verify that missing or invalid totals leave only the affected fields unavailable.
- Read multiple manifests whose combined input exceeds 64 MiB but whose individual working sets fit. Confirm that the scan completes. Reject an oversized manifest before any chunk read or remote cache request. Test an object that grows during caching, inline content and a size mismatch during the read.
- Test a million distinct paths, duplicate paths across manifests and shared Puffin sizes. Force the hash set and partition map to exhaust their reservations separately. Expect summary totals for the first and complete file measurements with unavailable skew for the second.
- Let A finish at 40 seconds and B time out mid-manifest at 110 seconds. Expect no point for B. Restart at the checkpoint and verify B runs first. An 80-second scan now completes. Repeat with B exceeding the full scan window and verify **Scan deadline** and only available summary totals. Also time out the first table of a new sweep. In both full-window failures, restart after publication but before cursor advancement and verify the next table progresses without rescanning the failed table until the next daily sweep, even with no summary.
- Use the [cumulative limit fixture](https://github.com/seaweedfs/seaweedfs/blob/a344a3ef0f9e1f09b9e4e2160d73c1c16a028e3b/weed/s3api/s3tables/iceberg_manifest_size_test.go#L168) with inputs that pass individually and exceed the limit together. Verify that the shared reader stops the scan, no partial totals are published and a fresh reader can process the next table.
- Verify that a damaged second entry leaves no partial totals and that requesting skew still opens each manifest once. Cancel inside a manifest and check that the reader closes before visiting another entry. Compare visitor results with `ReadManifest` for wide manifests with 10, 50 and 200 columns and for typed partitions across spec changes. The 18,000-file, 50-column case must pass normal expansion checks and finish within budget on its own. Verify that a `column_sizes` value encoded as a string fails decoding. Measure peak memory with both slices active. Exhaust the budget during decompression and after one manifest. Check that no partial counts escape, readers close and the next table progresses.
- Compare encrypted metadata, lists and manifests with plaintext fixtures for SSE-S3 and SSE-KMS. Withhold each key in turn. Expect **Encrypted, key not available** and summary totals only when table metadata is readable. Include SSE-C, a missing key on the second manifest and a KMS call that hits the scan deadline. Force the plaintext buffer to exceed the remaining budget and verify decryption never starts.
- Cover empty tables, mixed specs, duplicate references, equality deletes, malformed manifests and missing metadata. Verify another healthy table progresses and previous good values remain dated. Test retry and daily windows using a controlled clock.
- Instrument catalog RPCs, manifest reads, decoded bytes, peak memory and elapsed time for cold, unchanged and one-table-changed passes. For unchanged, verified inputs with complete cached measurements expect zero manifest reads outside forced validation. For one changed table only its manifests should be read. Open 100 dashboard pages during a blocked scan and require zero additional manifest reads and zero scan starts. Verify cancellation releases all slots and retries stay bounded.

### AWS compatibility and local choices

The [AWS configuration model](https://github.com/aws/aws-sdk-go-v2/blob/dabcc4e24717a8c090e1eec592b8bd892c35c0c3/service/s3tables/types/types.go) defines basic metrics for every configuration, mutually exclusive include and exclude filters and a maximum of 50 entries per list. On AWS the request Region fixes the home Region at creation. In SeaweedFS all four operations use the handler's home Region even when the signing Region differs. Follow the [AWS permissions reference](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-storage-lens-permissions.html) and the [SDK operation requirements](https://github.com/aws/aws-sdk-go-v2/blob/dabcc4e24717a8c090e1eec592b8bd892c35c0c3/service/s3tables/api_op_PutStorageLensConfiguration.go) for the four named actions and conditional tag permissions above. Organization and destination permissions apply to options excluded from v1.

Use the [AWS metrics glossary](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-storage-lens-metrics-glossary.html) for AWS names, tiers and dimensions. The measurement table above defines the supported SeaweedFS subset. Current snapshot bytes, the 30-day history, nonnumeric local principals, single-Region scope and Admin-only presentation are local choices. The API returns configuration settings. Metric values are available through Admin. Benchmark the proposed budgets before making them defaults.

Activity telemetry, organization-wide and cross-Region collection, CloudWatch, S3 exports and operational Iceberg tables are follow-up work. A table exporter would need independent destination permissions, encryption, retention and exclusion of its own output from collection.
