#!/usr/bin/env python3
"""Volume and concurrency: what a store that cannot order commits gets wrong.

A Lance commit writes the next manifest with put-if-not-exists, and this store
evaluates that precondition at the object's owner filer under a per-path lock.
The catalog stays out of the commit path, so everything here is between the
connector and the S3 gateway - and every assertion is one that a store which
lets two writers both create version N would fail: a lost append shows as a
short count, a lost version as a gap in the history.

Roles, chosen with --role:

  bulk     one large write, spread over many tasks and so many fragments, each
           data file past lance's 5MB upload part size
  threads  several threads of one Spark application committing to one table at
           once: appends, then UPDATE and DELETE on disjoint rows
  setup    creates the table the writer processes share
  writer   one of several Spark applications appending to the shared table at
           once, run side by side by the Go harness
  verify   checks the shared table once every writer is done
"""

import sys
import threading

from pyspark.sql import functions as F

from spark_lance_common import (
    CATALOG,
    check,
    count,
    parser,
    read_location,
    session,
    step,
)

SHARED_TABLE = "shared"


def table_name(args, name):
    return f"{CATALOG}.`{args.bucket}`.{args.namespace}.{name}"


def latest_version(spark, table, start):
    """The highest version that reads, found by walking up from start."""
    version = start
    while True:
        try:
            spark.sql(f"SELECT count(*) FROM {table} VERSION AS OF {version + 1}").collect()
        except Exception:  # noqa: BLE001 - the first version that does not exist
            return version
        version += 1


def run_threads(work, workers):
    errors = []

    def wrap(worker):
        try:
            work(worker)
        except Exception as err:  # noqa: BLE001 - collected and reported below
            errors.append((worker, str(err).splitlines()[0][:300]))

    threads = [threading.Thread(target=wrap, args=(w,)) for w in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return errors


def bulk(spark, args):
    step(f"bulk: {args.rows} rows of {args.dim}-dim vectors over {args.partitions} tasks")
    table = table_name(args, "bulk")
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    # Each element is a small integer, so sums over floats are exact and the
    # whole table can be checked without reading it back row by row.
    data = spark.range(0, args.rows, numPartitions=args.partitions).select(
        F.col("id"),
        F.concat(F.lit("row-"), F.col("id").cast("string")).alias("title"),
        F.array(*[((F.col("id") % 1000) + d).cast("float") for d in range(args.dim)]).alias("vector"),
    )
    data.writeTo(table).using("lance").create()

    stats = spark.sql(
        f"""SELECT count(*), count(DISTINCT id), sum(id), min(id), max(id),
                   sum(CAST(vector[0] AS DOUBLE)), sum(CAST(vector[{args.dim - 1}] AS DOUBLE)),
                   count(DISTINCT _fragid)
            FROM {table}"""
    ).collect()[0]
    n, distinct, total, low, high, first, last, fragments = stats
    print(f"bulk read back -> rows={n} distinct={distinct} sum={total} min={low} max={high} fragments={fragments}")
    want_first = sum(i % 1000 for i in range(args.rows))
    check(n == args.rows, f"read back {n} rows, want {args.rows}")
    check(distinct == args.rows, f"{args.rows - distinct} ids came back more than once")
    check(total == args.rows * (args.rows - 1) // 2, f"sum(id) is {total}, rows were lost or changed")
    check((low, high) == (0, args.rows - 1), f"ids span {low}..{high}, want 0..{args.rows - 1}")
    check(first == want_first, f"sum(vector[0]) is {first}, want {want_first}: vector data was corrupted")
    check(
        last == want_first + (args.dim - 1) * args.rows,
        f"sum(vector[{args.dim - 1}]) is {last}: vector data was corrupted",
    )
    # Every task writes its own fragment; one fragment would mean the write was
    # not spread and nothing here was exercised in parallel.
    check(fragments >= args.partitions, f"{fragments} fragments, want at least {args.partitions}")

    # A filter, so a read that only touches some fragments is right as well.
    window = count(spark, f"SELECT count(*) FROM {table} WHERE id >= 1000 AND id < 2000")
    check(window == 1000, f"a range filter returned {window} rows, want 1000")

    # Straight off the location, with no catalog in the path.
    location = f"s3://{args.bucket}/{args.namespace}/bulk"
    direct = read_location(spark, args, location).count()
    check(direct == args.rows, f"a direct read got {direct} rows, want {args.rows}")

    # And appending to it, so the second commit lands on a dataset this big.
    spark.range(args.rows, args.rows + 100).select(
        F.col("id"),
        F.lit("appended").alias("title"),
        F.array(*[F.lit(0.0).cast("float") for _ in range(args.dim)]).alias("vector"),
    ).writeTo(table).append()
    after = count(spark, f"SELECT count(*) FROM {table}")
    check(after == args.rows + 100, f"after appending, {after} rows, want {args.rows + 100}")


def threads(spark, args):
    table = table_name(args, "threads")
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"CREATE TABLE {table} (id BIGINT, worker INT, title STRING) USING lance")
    base = latest_version(spark, table, 1)

    step(f"threads: {args.workers} threads x {args.commits} appends into one table at once")

    def append(worker):
        for i in range(args.commits):
            first = (worker * args.commits + i) * args.batch
            spark.range(first, first + args.batch).select(
                F.col("id"), F.lit(worker).alias("worker"), F.lit("new").alias("title")
            ).writeTo(table).append()

    errors = run_threads(append, args.workers)
    check(not errors, f"concurrent appends failed: {errors}")
    want = args.workers * args.commits * args.batch
    n, distinct = spark.sql(f"SELECT count(*), count(DISTINCT id) FROM {table}").collect()[0]
    print(f"after concurrent appends -> rows={n} distinct={distinct}")
    check(n == want, f"{n} rows after concurrent appends, want {want}: an append was lost")
    check(distinct == want, "an append landed twice")
    # Every commit took its own version: none was overwritten by another.
    commits = args.workers * args.commits
    latest = latest_version(spark, table, base)
    print(f"versions -> {base} before, {latest} after {commits} commits")
    check(latest == base + commits, f"history went from {base} to {latest}, want {base + commits}")

    step(f"threads: {args.workers} threads UPDATE their own rows at once")

    def update(worker):
        spark.sql(f"UPDATE {table} SET title = 'updated-{worker}' WHERE worker = {worker}")

    errors = run_threads(update, args.workers)
    check(not errors, f"concurrent updates failed: {errors}")
    titles = {
        r[0]: (r[1], r[2])
        for r in spark.sql(
            f"SELECT worker, count(DISTINCT title), first(title) FROM {table} GROUP BY worker"
        ).collect()
    }
    print(f"after concurrent updates -> {dict(sorted(titles.items()))}")
    for worker in range(args.workers):
        distinct_titles, title = titles.get(worker, (0, None))
        check(
            distinct_titles == 1 and title == f"updated-{worker}",
            f"worker {worker}'s update was lost or partial: {titles.get(worker)}",
        )
    check(count(spark, f"SELECT count(*) FROM {table}") == want, "concurrent updates changed the row count")

    step(f"threads: {args.workers} threads DELETE most of their own rows at once")
    keep = args.batch  # the first batch of every worker stays

    def delete(worker):
        first_kept = worker * args.commits * args.batch
        spark.sql(f"DELETE FROM {table} WHERE worker = {worker} AND id >= {first_kept + keep}")

    errors = run_threads(delete, args.workers)
    check(not errors, f"concurrent deletes failed: {errors}")
    left = {r[0]: r[1] for r in spark.sql(f"SELECT worker, count(*) FROM {table} GROUP BY worker").collect()}
    print(f"after concurrent deletes -> {dict(sorted(left.items()))}")
    check(
        left == {w: keep for w in range(args.workers)},
        f"after deleting, rows per worker are {left}, want {keep} each",
    )


def setup(spark, args):
    step("setup: the table the writer processes share")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.`{args.bucket}`.{args.namespace}")
    table = table_name(args, SHARED_TABLE)
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"CREATE TABLE {table} (id BIGINT, writer INT, thread INT) USING lance")
    print(f"created {table} at version {latest_version(spark, table, 1)}")


def writer(spark, args):
    table = table_name(args, SHARED_TABLE)
    step(f"writer {args.writer_id}: {args.workers} threads x {args.commits} appends")

    def append(thread):
        for i in range(args.commits):
            slot = ((args.writer_id * args.workers + thread) * args.commits + i)
            first = slot * args.batch
            spark.range(first, first + args.batch).select(
                F.col("id"),
                F.lit(args.writer_id).alias("writer"),
                F.lit(thread).alias("thread"),
            ).writeTo(table).append()

    errors = run_threads(append, args.workers)
    check(not errors, f"writer {args.writer_id}: appends failed: {errors}")
    print(f"writer {args.writer_id} committed {args.workers * args.commits} appends")


def verify(spark, args):
    table = table_name(args, SHARED_TABLE)
    step(f"verify: {args.writers} writers x {args.workers} threads x {args.commits} appends")
    commits = args.writers * args.workers * args.commits
    want = commits * args.batch
    n, distinct, total = spark.sql(f"SELECT count(*), count(DISTINCT id), sum(id) FROM {table}").collect()[0]
    print(f"shared table -> rows={n} distinct={distinct}")
    check(n == want, f"{n} rows, want {want}: an append from one of the writers was lost")
    check(distinct == want, "an append landed twice")
    check(total == want * (want - 1) // 2, f"sum(id) is {total}: a batch was lost or changed")
    per_writer = {r[0]: r[1] for r in spark.sql(f"SELECT writer, count(*) FROM {table} GROUP BY writer").collect()}
    print(f"rows per writer -> {dict(sorted(per_writer.items()))}")
    check(
        per_writer == {w: want // args.writers for w in range(args.writers)},
        f"rows per writer are {per_writer}",
    )
    # Version 1 is the empty table setup made; each append is one more.
    latest = latest_version(spark, table, 1)
    print(f"latest version -> {latest}")
    check(latest == 1 + commits, f"the history ends at version {latest}, want {1 + commits}")
    # And every version on the way is whole: version 1 + k holds k batches.
    for version in (2, 1 + commits // 2, 1 + commits):
        rows = count(spark, f"SELECT count(*) FROM {table} VERSION AS OF {version}")
        check(rows == (version - 1) * args.batch, f"version {version} holds {rows} rows, want {(version - 1) * args.batch}")


def main():
    p = parser(__doc__)
    p.add_argument("--role", required=True, choices=["bulk", "threads", "setup", "writer", "verify"])
    p.add_argument("--namespace", default="writes")
    p.add_argument("--rows", type=int, default=200_000)
    p.add_argument("--dim", type=int, default=64)
    p.add_argument("--partitions", type=int, default=8)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--commits", type=int, default=5)
    p.add_argument("--batch", type=int, default=100)
    p.add_argument("--writers", type=int, default=2)
    p.add_argument("--writer-id", type=int, default=0)
    args = p.parse_args()

    spark = session(f"SeaweedFS Lance writes ({args.role})", args)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.`{args.bucket}`.{args.namespace}")
    {"bulk": bulk, "threads": threads, "setup": setup, "writer": writer, "verify": verify}[args.role](spark, args)
    spark.stop()
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
