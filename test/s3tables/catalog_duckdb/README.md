# DuckDB Iceberg Integration Test

Drives the SeaweedFS Iceberg REST catalog with DuckDB the way S3 Tables users
do, with pyiceberg on the other side of the same tables. Two tests, one cluster
each:

- `TestDuckDBIcebergCatalog` (`duckdb_catalog.py`): connecting, DDL, DML and
  snapshots, and interop with pyiceberg (A-D below).
- `TestDuckDBIcebergConcurrency` (`duckdb_concurrency.py`): writers racing on
  one table (E below).

Both start `weed mini` with the Iceberg catalog, create a table bucket, and put
a recording proxy in front of the catalog. The clients talk to the proxy, so
every request is counted by how it authenticated, and every write is seen with
its requirements and the status it was answered with. A write answered with
anything but a 2xx, a 409, or a credential refusal (401, 403) fails the test.

## Connecting, DDL, DML, interop

| Step | What it proves |
| --- | --- |
| A1 | OAuth2 client credentials: DuckDB gets a token from `/v1/oauth/tokens`, lists, writes and reads |
| A2 | `ATTACH 'arn:aws:s3tables:…' (ENDPOINT_TYPE s3_tables, ENDPOINT …)`, the form AWS documents: DuckDB signs with SigV4, creates, writes and reads, and OAuth sees the same rows. The harness checks SigV4 requests really arrived |
| A3 | a wrong OAuth secret is refused with 401 and a wrong SigV4 key with 403, each within seconds, and the refused create leaves no table |
| B1 | 16 DuckDB types, from DECIMAL and TIMESTAMPTZ to LIST, STRUCT, MAP, UUID and TIME, round-trip through DuckDB and pyiceberg, NULLs included |
| B2 | ADD, RENAME and DROP COLUMN, then RENAME TO: old rows kept, both engines agree on schema and data |
| B3 | DROP TABLE removes the table and frees its name; DROP SCHEMA is refused while the schema holds a table, then succeeds |
| C1 | each INSERT is one append snapshot; CTAS holds exactly its query |
| C2 | DELETE, UPDATE, and DELETE of updated rows: DuckDB and pyiceberg read the same rows through the delete files |
| C3 | every snapshot reads back by `AT (VERSION => …)` and `AT (TIMESTAMP => …)`; unknown ones are refused |
| D1 | pyiceberg writes a table partitioned by identity, day and bucket, renames and adds columns, deletes rows: DuckDB reads every row identically |
| D2 | DuckDB prunes on each partition transform (fewer files read, per `EXPLAIN ANALYZE`) and returns what pyiceberg does |
| D3 | DuckDB inserts, deletes and updates in that table: pyiceberg reads the same rows, and the new file sits in the partition the spec gives it |

DuckDB's `AUTHORIZATION_TYPE 'sigv4'` does not work against a custom endpoint:
it derives the signing service from an AWS host name. The ARN form in A2 is the
documented one, and the run records the refusal in its SUMMARY line.

## Why concurrency matters

The catalog commits by compare-and-swap. When it loses that race it reloads the
table and re-applies the client's updates itself, which is safe only when the
client's requirements pin the snapshot it built on (`assert-ref-snapshot-id`).
With that requirement a lost race is a clean 409; without it, the retry stacks a
snapshot built on a stale parent onto the new one. So what DuckDB sends decides
whether a race is a conflict or a lost update, and this suite records both.

## Concurrent writers

Every writer records a statement in its ledger only after DuckDB reported it
committed, so the final contents of each table are known exactly.

| Step | What races | What must hold |
| --- | --- | --- |
| E1 | 4 DuckDB writers inserting into one table; again on a format-version 1 table | every committed row is there once, nothing else is; the current snapshot descends from every snapshot that was ever current |
| E2 | 2 DuckDB writers and 2 pyiceberg writers | the same, across engines |
| E3 | DuckDB `DELETE`/`UPDATE` on disjoint ranges against two inserters | the end state is exactly what the committed statements produce |
| E4 | pyiceberg adding columns while DuckDB inserts | committed rows all there, new columns visible, the table readable by both |
| E5 | 2 DuckDB readers counting while 2 writers commit | no reader fails, sees a count go backwards, or sees a count no commit leaves |
| E6 | a DuckDB transaction writing two tables against another writer on one of them | each transaction is in both tables or neither |
| E7 | two DuckDB processes creating the same table | one plain `CREATE TABLE` wins; `IF NOT EXISTS` does not fail for any other reason; the table is listed once |

A statement that lost its race may fail: DuckDB does not have to retry. It may
only fail with a commit conflict and leave nothing behind. The harness fails
any catalog write answered with something other than a 2xx or 409 (a
multi-table commit succeeds with 204), and logs per client which requirements
it sent and how many of its conflicts it retried itself.

A scenario DuckDB refuses on its own side (for example, writing a format-version
1 table) is reported as unsupported, not failed.

## What DuckDB 2.0.1 does

Recorded by the proxy, so they show up in the log of every run:

- Every write, single-table ones included, goes through
  `/v1/transactions/commit`, and every commit carries `assert-table-uuid` and
  `assert-ref-snapshot-id`; those after a schema read add
  `assert-current-schema-id`. A lost race is therefore always a 409.
- DuckDB retries most 409s itself: an `INSERT` that loses is rebuilt and
  committed again.
- It surfaces three kinds to the user instead: a `DELETE` that lost to a
  concurrent commit (its default isolation; `write.delete.isolation-level` =
  `snapshot` lets it re-apply), a commit whose table changed schema
  ("changed incompatibly while retrying commit"), and a `CREATE TABLE IF NOT
  EXISTS` that lost the create race. All three are DuckDB's choices; the
  catalog answered 409 each time.
- It does not write format-version 1 tables ("Not implemented"), so E1's v1
  half is reported unsupported.

## Running it

    cd test/s3tables/catalog_duckdb
    (cd ../../../weed && go build .)     # the harness runs this binary
    go test -v -timeout 30m .                                   # both
    go test -run TestDuckDBIcebergCatalog -v -timeout 30m .     # A-D only

Skipped without Docker, in `-short` mode, and when the client image has no
iceberg extension. `Dockerfile.client` installs the extensions at build time,
which needs `extensions.duckdb.org`.

- `DUCKDB_ICEBERG_CLIENT_IMAGE=<image>` uses an image already built. The
  harness mounts the `.py` files of this checkout into it.
- `DUCKDB_ICEBERG_ONLY=A2,E1` runs only those scenarios, in whichever test has
  them.
