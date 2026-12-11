# Spark Lance Integration Tests

Drives the SeaweedFS Lance Namespace with Spark 4, through the Lance Spark
connector's DSV2 catalog. The Lance counterpart of `catalog_spark`, which does
the same for the Iceberg REST catalog.

## Why Spark

Spark is the engine most likely to be pointed at a lakehouse, and it reaches the
catalog over the same Lance Namespace routes as every other client. Between this
and `catalog_lancedb`, the catalog is exercised by the two clients people
actually use, rather than only by the protocol's reference implementation.

## The tests

Every test starts its own `weed mini` cluster with S3 and the Lance Namespace
enabled, creates a table bucket declared `LANCE`, and runs one or more drivers
from this directory inside the stock `apache/spark:4.0.1` image, with the
connector (`org.lance:lance-spark-bundle-4.0_2.13:0.9.0`) pulled from Maven at
submit time. Each driver prints what every step did and ends with `PASS`, or
with a `FAIL:` line naming the step.

| Test | Driver | What it proves |
| --- | --- | --- |
| `TestSparkLanceNamespace` | `spark_lance_ops.py` | the basics: create a namespace and a table, write, read back, keep the vector type, filter, append again, read straight off the location |
| `TestSparkLanceTableLifecycle` | `spark_lance_lifecycle.py` | CTAS; every DataFrameWriterV2 mode and `INSERT OVERWRITE`; time travel (`VERSION AS OF`, `option("version")`); `DELETE`, `UPDATE`, `MERGE INTO`; `RENAME` within and across namespaces; the refusals for a wrong secret, a taken name, a non-empty or cascading namespace drop; `DROP TABLE` versus `DROP TABLE PURGE` |
| `TestSparkLanceBulkWrite` | `spark_lance_writes.py --role bulk` | one write spread over 8 tasks and fragments, with data files past lance's 5MB upload part size, checked row by row through sums and a range filter |
| `TestSparkLanceConcurrentCommits` | `spark_lance_writes.py --role threads / setup / writer / verify` | commits racing for one table each land once, as their own version - between threads of one application (appends, then `UPDATE` and `DELETE` of disjoint rows), and between two Spark applications appending at once |
| `TestSparkLanceInterop` | `spark_lance_interop.py` and `lance_client_ops.py` | Spark and LanceDB/pylance share tables through the catalog: LanceDB indexes and searches Spark's fixed-size vectors, pylance compacts and appends to a Spark table, Spark reads and appends to a LanceDB table, and a vector search finds a row Spark wrote after the index |

`spark_lance_common.py` holds what the Spark drivers share: the command line,
the session with the catalog registered as `lance`, and the checks.

### What the tests pin that is worth knowing

- **`DROP TABLE` without `PURGE` keeps the data.** The connector sends it as a
  deregister: the table leaves the catalog, the dataset stays readable at its
  location, and its namespace cannot be dropped while that data is there.
  `DROP TABLE ... PURGE` removes the data, after which the namespace can go.
- **Rename to an unqualified name, or one qualified from the bucket.**
  `ALTER TABLE lance.b.ns.t RENAME TO t2` stays in the namespace;
  `RENAME TO b.other.t2` moves it. Written with the catalog's own name in front
  (`RENAME TO lance.b.ns.t2`), the connector forwards `lance` as part of the
  destination namespace, which the catalog cannot resolve.
- **A vector column for indexing needs a fixed size.** Spark has no such type,
  so the size goes in a table property:
  `TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '8')`.
- Things the connector itself does not do, and which are therefore not tested
  here: `ALTER TABLE ... ADD COLUMNS` and dynamic partition overwrite
  (`overwritePartitions`).

## Configuration

The connector's catalog properties. The host names below are placeholders — the
tests pass dynamically allocated `host.docker.internal` ports, and a real
deployment uses whatever address the gateway answers on:

```
spark.sql.catalog.lance                        org.lance.spark.LanceNamespaceSparkCatalog
spark.sql.catalog.lance.impl                   rest
spark.sql.catalog.lance.uri                    http://seaweed:9101
spark.sql.catalog.lance.headers.x-api-key      <access-key>:<secret-key>
spark.sql.catalog.lance.storage.aws_endpoint   http://seaweed:8333
spark.sql.catalog.lance.storage.allow_http     true
spark.sql.catalog.lance.storage.aws_access_key_id      …
spark.sql.catalog.lance.storage.aws_secret_access_key  …
```

Anything under `storage.` is handed to lance as object_store options, so those
are object_store's key names rather than Spark's `s3a` ones. Credentials belong
there because a gateway without STS vends none — see the note in
`../catalog_lancedb/README.md`.

## Running them

    cd test/s3tables/catalog_spark_lance
    (cd ../../../weed && go build .)     # the harness runs this binary
    go test -count=1 -v -timeout 45m .

or one of them with `-run`, e.g. `-run TestSparkLanceInterop`. `-count=1`
matters: Go does not know the Python drivers are inputs, and would otherwise
replay a cached result after they change.

Skipped without Docker, and in `-short` mode. The first run downloads the Spark
image and the connector bundle, which is a few hundred megabytes; later runs
reuse both. The interop test also builds `../catalog_lancedb/Dockerfile.client`.

Environment variables:

| Variable | Effect |
| --- | --- |
| `SPARK_LANCE_IMAGE` | another Spark image (default `apache/spark:4.0.1`) |
| `SPARK_LANCE_PACKAGES` | another connector, matching the image's Spark and Scala (default `org.lance:lance-spark-bundle-4.0_2.13:0.9.0`) |
| `SPARK_LANCE_BULK_ROWS` | rows for the bulk write (default 200000, about 50MB) |
| `SPARK_LANCE_M2_REPO` | a local Maven repository to resolve the connector from before the network, for a machine that cannot reach Maven Central directly; fill it with `mvn dependency:get -Dartifact=<package>` |
| `SPARK_LANCE_CLIENT_IMAGE` | a prebuilt LanceDB client image, instead of building one; it needs the packages `Dockerfile.client` pins |
