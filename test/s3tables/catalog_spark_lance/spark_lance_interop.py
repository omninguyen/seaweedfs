#!/usr/bin/env python3
"""Spark's half of the interop suite: tables shared with LanceDB and pylance.

The catalog only records where a table lives; the dataset is the same Lance
format whichever engine wrote it. So a table written by Spark has to be one
LanceDB can index and search, and one LanceDB wrote has to be one Spark can
read and extend - through the same catalog, with each side seeing the other's
commits. lance_client_ops.py is the other half; the Go harness alternates them:

  spark  --step write   Spark creates the tables the client reads
  client --step read    LanceDB/pylance read, index, compact and write
  spark  --step read    Spark reads what the client did, and writes again
  client --step final   the client reads what Spark wrote last
"""

import sys

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, FloatType

from spark_lance_common import CATALOG, check, count, parser, session, step

DIM = 8
VECTOR_ROWS = 1024
FRAGMENT_COMMITS = 10
FRAGMENT_BATCH = 10
# The client's own table, and what each side adds to the other's tables.
CLIENT_ROWS = 16
CLIENT_APPENDED = 5
SPARK_APPENDED = 4
MARKER_ID = 5000


def write(spark, ns):
    step(f"spark_vectors: {VECTOR_ROWS} rows of fixed-size {DIM}-float vectors")
    vectors = f"{ns}.spark_vectors"
    # A vector index needs a fixed-size list. Spark has no such type, so the
    # connector takes the size as a table property and writes the column as
    # FixedSizeList(float, DIM).
    spark.sql(
        f"""CREATE TABLE {vectors} (id BIGINT, title STRING, vector ARRAY<FLOAT>) USING lance
        TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '{DIM}')"""
    )
    # id N sits near id N+1, so a search from one id lands in its neighbourhood.
    spark.range(0, VECTOR_ROWS).select(
        F.col("id"),
        F.concat(F.lit("row-"), F.col("id").cast("string")).alias("title"),
        F.array(*[(F.col("id") + d).cast("float") for d in range(DIM)]).alias("vector"),
    ).writeTo(vectors).append()
    check(count(spark, f"SELECT count(*) FROM {vectors}") == VECTOR_ROWS, "spark_vectors is short")

    step(f"spark_fragments: {FRAGMENT_COMMITS} commits of {FRAGMENT_BATCH} rows, for the client to compact")
    fragments = f"{ns}.spark_fragments"
    spark.sql(f"CREATE TABLE {fragments} (id BIGINT, title STRING) USING lance")  # version 1
    for i in range(FRAGMENT_COMMITS):  # versions 2 .. 11
        first = i * FRAGMENT_BATCH
        spark.range(first, first + FRAGMENT_BATCH).coalesce(1).select(
            F.col("id"), F.lit(f"batch-{i}").alias("title")
        ).writeTo(fragments).append()
    want = FRAGMENT_COMMITS * FRAGMENT_BATCH
    check(count(spark, f"SELECT count(*) FROM {fragments}") == want, "spark_fragments is short")


def read(spark, ns, bucket):
    step("a table LanceDB created, seen and extended by Spark")
    from_client = f"{ns}.from_lancedb"
    tables = [row[1] for row in spark.sql(f"SHOW TABLES IN {ns}").collect()]
    print(f"SHOW TABLES -> {tables}")
    check(any(t.endswith("from_lancedb") for t in tables), f"the client's table is not listed: {tables}")
    n = count(spark, f"SELECT count(*) FROM {from_client}")
    check(n == CLIENT_ROWS, f"Spark reads {n} rows of the client's table, want {CLIENT_ROWS}")
    fields = {f.name: f.dataType for f in spark.table(from_client).schema.fields}
    print(f"schema -> {[(k, v.simpleString()) for k, v in sorted(fields.items())]}")
    check(
        isinstance(fields.get("vector"), ArrayType) and isinstance(fields["vector"].elementType, FloatType),
        f"the client's fixed-size vector did not read as array<float>: {fields}",
    )
    rows = spark.sql(f"SELECT id, title, vector FROM {from_client} WHERE id = 3").collect()
    check(len(rows) == 1 and rows[0][1] == "row-3", f"the client's row 3 reads {rows}")
    check(list(rows[0][2]) == [float(3 + d) for d in range(DIM)], f"the client's vector reads {rows[0][2]}")
    # Spark writing into a table whose vector column is FixedSizeList: the
    # connector takes the size from the dataset's own schema.
    values = ", ".join(
        f"({i}, 'spark-{i}', array({', '.join(f'{float(i + d)}f' for d in range(DIM))}))"
        for i in range(CLIENT_ROWS, CLIENT_ROWS + SPARK_APPENDED)
    )
    spark.sql(f"INSERT INTO {from_client} VALUES {values}")
    n = count(spark, f"SELECT count(*) FROM {from_client}")
    check(n == CLIENT_ROWS + SPARK_APPENDED, f"after Spark's append, {n} rows")

    step("a Spark table the client compacted and appended to")
    fragments = f"{ns}.spark_fragments"
    want = FRAGMENT_COMMITS * FRAGMENT_BATCH + CLIENT_APPENDED
    n, distinct = spark.sql(f"SELECT count(*), count(DISTINCT id) FROM {fragments}").collect()[0]
    print(f"spark_fragments after compaction -> rows={n} distinct={distinct}")
    check(n == want and distinct == want, f"after the client's compaction and append, {n} rows ({distinct} distinct), want {want}")
    files = count(spark, f"SELECT count(DISTINCT _fragid) FROM {fragments}")
    print(f"fragments now -> {files}")
    check(files < FRAGMENT_COMMITS, f"{files} fragments: the client's compaction is not what Spark reads")
    # Compaction rewrites files but not history: a version from before it
    # still reads exactly as it did.
    for version, rows_then in ((2, FRAGMENT_BATCH), (1 + FRAGMENT_COMMITS, FRAGMENT_COMMITS * FRAGMENT_BATCH)):
        got = count(spark, f"SELECT count(*) FROM {fragments} VERSION AS OF {version}")
        check(got == rows_then, f"version {version} reads {got} rows after compaction, want {rows_then}")
    client_rows = count(spark, f"SELECT count(*) FROM {fragments} WHERE title = 'from-pylance'")
    check(client_rows == CLIENT_APPENDED, f"Spark sees {client_rows} of the client's appended rows, want {CLIENT_APPENDED}")

    step("a Spark table the client indexed, written to by Spark after the index")
    vectors = f"{ns}.spark_vectors"
    marker = ", ".join(f"{float(MARKER_ID + d)}f" for d in range(DIM))
    spark.sql(f"INSERT INTO {vectors} VALUES ({MARKER_ID}, 'marker', array({marker}))")
    n = count(spark, f"SELECT count(*) FROM {vectors}")
    check(n == VECTOR_ROWS + 1, f"after appending past the index, {n} rows")


def main():
    p = parser(__doc__)
    p.add_argument("--step", required=True, choices=["write", "read"])
    p.add_argument("--namespace", default="shared")
    args = p.parse_args()

    spark = session(f"SeaweedFS Lance interop ({args.step})", args)
    ns = f"{CATALOG}.`{args.bucket}`.{args.namespace}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    if args.step == "write":
        write(spark, ns)
    else:
        read(spark, ns, args.bucket)
    spark.stop()
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
