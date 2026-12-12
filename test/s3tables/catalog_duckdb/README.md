# DuckDB Iceberg Integration Test

Drives the SeaweedFS Iceberg REST catalog with DuckDB, starting with what
matters most for a catalog many engines write to: concurrent commits.

## Why concurrency first

The catalog commits by compare-and-swap. When it loses that race it reloads the
table and re-applies the client's updates itself, which is safe only when the
client's requirements pin the snapshot it built on (`assert-ref-snapshot-id`).
With that requirement a lost race is a clean 409; without it, the retry stacks a
snapshot built on a stale parent onto the new one. So what DuckDB sends decides
whether a race is a conflict or a lost update, and this suite records both.

## What it does

`TestDuckDBIcebergConcurrency` starts `weed mini` with the Iceberg catalog,
creates a table bucket, and puts a recording proxy in front of the catalog. The
clients talk to the proxy, so every commit is seen with its requirements and the
status it was answered with. Then it runs `duckdb_iceberg_ops.py` in a container.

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
    go test -run TestDuckDBIcebergConcurrency -v -timeout 30m .

Skipped without Docker, in `-short` mode, and when the client image has no
iceberg extension. `Dockerfile.client` installs the extensions at build time,
which needs `extensions.duckdb.org`.

- `DUCKDB_ICEBERG_CLIENT_IMAGE=<image>` uses an image already built. The
  harness mounts `duckdb_iceberg_ops.py` into it.
- `DUCKDB_ICEBERG_ONLY=E1,E6` runs only those scenarios.
