#!/usr/bin/env python3
"""The LanceDB/pylance half of the Spark interop suite.

Runs in the client image of ../catalog_lancedb. See spark_lance_interop.py for
how the two halves take turns; the table shapes and counts are shared with it.

  --step read    after Spark wrote: index and search Spark's vectors, compact
                 and append to Spark's many-fragment table, create a table of
                 the client's own
  --step final   after Spark wrote again: see Spark's rows in the client's
                 table, and Spark's post-index row in a vector search
"""

import argparse
import sys
import warnings

warnings.filterwarnings("ignore")

import lance  # noqa: E402
import lancedb  # noqa: E402
import pyarrow as pa  # noqa: E402

DIM = 8
VECTOR_ROWS = 1024
FRAGMENT_COMMITS = 10
FRAGMENT_BATCH = 10
CLIENT_ROWS = 16
CLIENT_APPENDED = 5
SPARK_APPENDED = 4
MARKER_ID = 5000


def check(condition, message):
    if not condition:
        print(f"FAIL: {message}", file=sys.stderr, flush=True)
        raise SystemExit(1)


def step(message):
    print(f"--- {message}", flush=True)


def vector_rows(first, count):
    return pa.table(
        {
            "id": pa.array(list(range(first, first + count)), type=pa.int64()),
            "title": pa.array([f"row-{i}" for i in range(first, first + count)]),
            "vector": pa.array(
                [[float(i + d) for d in range(DIM)] for i in range(first, first + count)],
                type=pa.list_(pa.float32(), DIM),
            ),
        }
    )


def read(db, args, storage, path):
    step("Spark's vectors: open through the catalog, check the type, index, search")
    vectors = db.open_table("spark_vectors", namespace_path=path, storage_options=storage)
    rows = vectors.count_rows()
    print(f"spark_vectors -> {rows} rows, schema {vectors.schema}")
    check(rows == VECTOR_ROWS, f"read {rows} rows of Spark's table, want {VECTOR_ROWS}")
    vector_type = vectors.schema.field("vector").type
    check(
        pa.types.is_fixed_size_list(vector_type)
        and vector_type.list_size == DIM
        and pa.types.is_float32(vector_type.value_type),
        f"Spark wrote the vector column as {vector_type}, want fixed_size_list<float>[{DIM}]",
    )
    # An index writes files into the table's own directory; Spark's table has
    # to take them like any other.
    vectors.create_index(
        metric="l2", vector_column_name="vector", index_type="IVF_PQ", num_partitions=1, num_sub_vectors=4
    )
    indices = vectors.list_indices()
    print(f"create_index -> {indices}")
    check(len(indices) >= 1, "no index was created on Spark's table")
    hits = [h["id"] for h in vectors.search([float(1 + d) for d in range(DIM)]).limit(3).to_list()]
    print(f"search -> {hits}")
    # IVF_PQ quantizes, so the answer is a neighbourhood rather than an exact id.
    check(len(hits) == 3 and all(i <= 5 for i in hits), f"search returned {hits}, not the neighbourhood of id 1")
    filtered = vectors.search().where("id < 5").limit(10).to_list()
    check(len(filtered) == 5, f"a filtered scan of Spark's table returned {len(filtered)} rows, want 5")

    step("Spark's many-fragment table: compact it, then append to it")
    location = f"s3://{args.bucket}/{args.namespace}/spark_fragments"
    dataset = lance.dataset(location, storage_options=storage)
    before_fragments = len(dataset.get_fragments())
    before_version = dataset.version
    print(f"spark_fragments -> version {before_version}, {before_fragments} fragments, {dataset.count_rows()} rows")
    check(
        before_version == 1 + FRAGMENT_COMMITS,
        f"Spark's table is at version {before_version}, want {1 + FRAGMENT_COMMITS}",
    )
    check(before_fragments >= FRAGMENT_COMMITS, f"Spark's table has {before_fragments} fragments, want {FRAGMENT_COMMITS}")
    metrics = dataset.optimize.compact_files()
    dataset = lance.dataset(location, storage_options=storage)
    after_fragments = len(dataset.get_fragments())
    print(f"compact_files -> {metrics}; now version {dataset.version}, {after_fragments} fragments")
    check(after_fragments < before_fragments, "compaction did not reduce the fragments")
    check(dataset.version > before_version, "compaction did not commit a new version")
    check(
        dataset.count_rows() == FRAGMENT_COMMITS * FRAGMENT_BATCH,
        f"compaction changed the row count to {dataset.count_rows()}",
    )
    appended = pa.table(
        {
            "id": pa.array(list(range(1000, 1000 + CLIENT_APPENDED)), type=pa.int64()),
            "title": pa.array(["from-pylance"] * CLIENT_APPENDED),
        }
    )
    lance.write_dataset(appended, location, mode="append", storage_options=storage)
    dataset = lance.dataset(location, storage_options=storage)
    check(
        dataset.count_rows() == FRAGMENT_COMMITS * FRAGMENT_BATCH + CLIENT_APPENDED,
        "pylance's append to Spark's table did not land",
    )

    step("a table of the client's own, created through the catalog")
    created = db.create_table(
        "from_lancedb", data=vector_rows(0, CLIENT_ROWS), namespace_path=path, storage_options=storage
    )
    check(created.count_rows() == CLIENT_ROWS, "create_table wrote the wrong number of rows")


def final(db, args, storage, path):
    step("the client's table, with Spark's rows in it")
    table = db.open_table("from_lancedb", namespace_path=path, storage_options=storage)
    rows = table.count_rows()
    print(f"from_lancedb -> {rows} rows")
    check(rows == CLIENT_ROWS + SPARK_APPENDED, f"read {rows} rows, want {CLIENT_ROWS + SPARK_APPENDED}")
    spark_rows = table.search().where(f"id >= {CLIENT_ROWS}").limit(100).to_list()
    check(
        sorted(r["id"] for r in spark_rows) == list(range(CLIENT_ROWS, CLIENT_ROWS + SPARK_APPENDED)),
        f"Spark's rows read as {[r['id'] for r in spark_rows]}",
    )
    for r in spark_rows:
        check(r["title"] == f"spark-{r['id']}", f"Spark's row {r['id']} has title {r['title']!r}")
        check(list(r["vector"]) == [float(r["id"] + d) for d in range(DIM)], f"Spark's row {r['id']} has vector {r['vector']}")
    vector_type = table.schema.field("vector").type
    check(pa.types.is_fixed_size_list(vector_type), f"Spark's append changed the vector type to {vector_type}")

    step("Spark's row written after the index, found by a vector search")
    vectors = db.open_table("spark_vectors", namespace_path=path, storage_options=storage)
    check(vectors.count_rows() == VECTOR_ROWS + 1, f"spark_vectors has {vectors.count_rows()} rows")
    check(len(vectors.list_indices()) >= 1, "Spark's write dropped the client's index")
    # The row is not in the index yet, so this also proves the search covers
    # what was written since.
    hits = vectors.search([float(MARKER_ID + d) for d in range(DIM)]).limit(1).to_list()
    print(f"search for Spark's marker -> {[h['id'] for h in hits]}")
    check(hits and hits[0]["id"] == MARKER_ID, f"the search did not find Spark's post-index row: {hits}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--step", required=True, choices=["read", "final"])
    p.add_argument("--namespace-url", required=True)
    p.add_argument("--s3-endpoint", required=True)
    p.add_argument("--bucket", required=True)
    p.add_argument("--namespace", default="shared")
    p.add_argument("--access-key", default="any")
    p.add_argument("--secret-key", default="any")
    args = p.parse_args()

    # The namespace vends an endpoint correct for its own host; a container
    # reaches the gateway by another name, so the endpoint is given here, and
    # the credentials too, for a deployment without STS.
    storage = {
        "aws_endpoint": args.s3_endpoint,
        "allow_http": "true",
        "aws_access_key_id": args.access_key,
        "aws_secret_access_key": args.secret_key,
        "aws_region": "us-east-1",
    }
    db = lancedb.connect_namespace(
        "rest",
        {"uri": args.namespace_url, "header.x-api-key": f"{args.access_key}:{args.secret_key}"},
        storage_options=storage,
    )
    print(f"lancedb {lancedb.__version__}, pylance {lance.__version__}, connected to {args.namespace_url}")
    path = [args.bucket, args.namespace]
    {"read": read, "final": final}[args.step](db, args, storage, path)
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
