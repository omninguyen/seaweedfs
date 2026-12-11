#!/usr/bin/env python3
"""The life of a Lance table driven from Spark, through the catalog.

spark_lance_ops.py proves a table can be created, written and read. This one
walks everything else Spark does to a table once it exists - every way of
writing it, its version history, row-level changes, renaming, the refusals a
client should see, and the two ways of dropping it - because each of those is a
different conversation with the catalog or the store, and each has gone wrong
somewhere for some catalog.
"""

import sys

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, FloatType

from spark_lance_common import (
    CATALOG,
    check,
    count,
    expect_failure,
    parser,
    read_location,
    session,
    step,
)


def ids(spark, table, where=""):
    clause = f" WHERE {where}" if where else ""
    return [row[0] for row in spark.sql(f"SELECT id FROM {table}{clause} ORDER BY id").collect()]


def main():
    p = parser(__doc__)
    p.add_argument("--namespace", default="lifecycle")
    args = p.parse_args()

    # A second catalog on the same namespace with a wrong secret, to see the
    # refusal a misconfigured client gets.
    spark = session("SeaweedFS Lance lifecycle", args, extra_catalogs={"lance_badkey": "not-the-secret"})

    bucket = f"`{args.bucket}`"
    ns = f"{CATALOG}.{bucket}.{args.namespace}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")

    # ------------------------------------------------------------------
    step("1. CTAS: create and fill a table in one statement")
    source = spark.range(0, 50).select(
        F.col("id"),
        F.concat(F.lit("row-"), F.col("id").cast("string")).alias("title"),
        F.array(*[(F.col("id") + d).cast("float") for d in range(4)]).alias("vector"),
    )
    source.createOrReplaceTempView("source")
    ctas = f"{ns}.ctas"
    spark.sql(f"CREATE TABLE {ctas} USING lance AS SELECT * FROM source")
    n = count(spark, f"SELECT count(*) FROM {ctas}")
    print(f"CTAS -> {n} rows")
    check(n == 50, f"CTAS wrote {n} rows, want 50")
    fields = {f.name: f.dataType for f in spark.table(ctas).schema.fields}
    check(
        isinstance(fields.get("vector"), ArrayType) and isinstance(fields["vector"].elementType, FloatType),
        f"CTAS lost the vector type: {fields}",
    )
    check(
        sum(ids(spark, ctas)) == sum(range(50)),
        "CTAS read back the wrong ids",
    )

    # ------------------------------------------------------------------
    step("2. DataFrameWriterV2: create, append, overwrite, createOrReplace, replace")
    df = spark.range(0, 10).select(F.col("id"), F.concat(F.lit("r"), F.col("id").cast("string")).alias("title"))
    dfw = f"{ns}.dfwriter"
    df.writeTo(dfw).using("lance").create()
    check(spark.table(dfw).count() == 10, "writeTo().create() did not write 10 rows")
    df.writeTo(dfw).append()
    check(spark.table(dfw).count() == 20, "writeTo().append() did not add 10 rows")
    # A static overwrite of everything (the condition is always true) replaces
    # the contents in one commit.
    df.limit(7).writeTo(dfw).overwrite(F.lit(True))
    check(spark.table(dfw).count() == 7, "writeTo().overwrite(true) did not leave 7 rows")
    df.writeTo(dfw).using("lance").createOrReplace()
    check(spark.table(dfw).count() == 10, "writeTo().createOrReplace() did not leave 10 rows")
    df.limit(3).writeTo(dfw).using("lance").replace()
    check(spark.table(dfw).count() == 3, "writeTo().replace() did not leave 3 rows")
    print(f"DataFrameWriterV2 -> {ids(spark, dfw)}")

    # INSERT OVERWRITE is the SQL spelling of the same thing.
    spark.sql(f"INSERT OVERWRITE {dfw} VALUES (100, 'hundred')")
    check(ids(spark, dfw) == [100], f"INSERT OVERWRITE left {ids(spark, dfw)}, want [100]")

    # ------------------------------------------------------------------
    step("3. Time travel: every commit is a version that stays readable")
    tt = f"{ns}.history"
    spark.sql(f"CREATE TABLE {tt} (id BIGINT, title STRING) USING lance")          # version 1, empty
    spark.sql(f"INSERT INTO {tt} VALUES (1, 'one'), (2, 'two'), (3, 'three')")      # version 2
    spark.sql(f"INSERT INTO {tt} VALUES (4, 'four')")                               # version 3
    by_version = {v: count(spark, f"SELECT count(*) FROM {tt} VERSION AS OF {v}") for v in (1, 2, 3)}
    print(f"VERSION AS OF -> {by_version}")
    check(by_version == {1: 0, 2: 3, 3: 4}, f"time travel read {by_version}, want {{1: 0, 2: 3, 3: 4}}")
    # The DataFrame spelling, through the catalog and straight off the location.
    via_option = spark.read.option("version", "2").table(tt).count()
    check(via_option == 3, f"option('version', 2) read {via_option} rows, want 3")
    location = f"s3://{args.bucket}/{args.namespace}/history"
    direct_v2 = read_location(spark, args, location, version=2).count()
    check(direct_v2 == 3, f"a direct read of version 2 got {direct_v2} rows, want 3")

    # ------------------------------------------------------------------
    step("4. Row-level changes: DELETE, UPDATE, MERGE INTO")
    spark.sql(f"DELETE FROM {tt} WHERE id = 1")
    check(ids(spark, tt) == [2, 3, 4], f"DELETE left {ids(spark, tt)}")
    spark.sql(f"UPDATE {tt} SET title = 'TWO' WHERE id = 2")
    title = spark.sql(f"SELECT title FROM {tt} WHERE id = 2").collect()[0][0]
    check(title == "TWO", f"UPDATE left title {title!r}, want 'TWO'")
    spark.sql(
        f"""MERGE INTO {tt} AS t
        USING (SELECT 3L AS id, 'THREE' AS title UNION ALL SELECT 5L, 'five') AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *"""
    )
    rows = {r[0]: r[1] for r in spark.sql(f"SELECT id, title FROM {tt}").collect()}
    print(f"after MERGE -> {dict(sorted(rows.items()))}")
    check(
        rows == {2: "TWO", 3: "THREE", 4: "four", 5: "five"},
        f"MERGE INTO left {rows}",
    )
    # Rewriting rows is a commit too: the history before it is still there.
    check(
        count(spark, f"SELECT count(*) FROM {tt} VERSION AS OF 3") == 4
        and ids(spark, f"{tt} VERSION AS OF 3") == [1, 2, 3, 4],
        "the version before the row-level changes is no longer readable as it was",
    )

    # ------------------------------------------------------------------
    step("5. Rename: the catalog entry moves, the data stays put and stays whole")
    # Spark hands the connector the new name as written. Unqualified, it is the
    # new table name and the table stays in its namespace. (Written with the
    # catalog's own name in front, the connector forwards that name as part of
    # the namespace, which no catalog can resolve - so it is written plainly.)
    spark.sql(f"ALTER TABLE {tt} RENAME TO history_renamed")
    renamed = f"{ns}.history_renamed"
    tables = [row[1] for row in spark.sql(f"SHOW TABLES IN {ns}").collect()]
    print(f"SHOW TABLES after rename -> {tables}")
    check(any(t.endswith("history_renamed") for t in tables), f"the renamed table is not listed: {tables}")
    check(
        not any(t.endswith("$history") or t == "history" for t in tables),
        f"the old name is still listed: {tables}",
    )
    expect_failure(lambda: spark.table(tt).count(), "reading the old name", "not found", "cannot be found")
    check(ids(spark, renamed) == [2, 3, 4, 5], f"the renamed table reads {ids(spark, renamed)}")
    check(
        count(spark, f"SELECT count(*) FROM {renamed} VERSION AS OF 2") == 3,
        "the renamed table lost its version history",
    )
    spark.sql(f"INSERT INTO {renamed} VALUES (6, 'six')")
    check(count(spark, f"SELECT count(*) FROM {renamed}") == 5, "the renamed table does not take writes")

    # Into another namespace of the same bucket: the namespace is named from the
    # catalog's root, so the bucket leads it.
    archive = f"{CATALOG}.{bucket}.archive"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {archive}")
    spark.sql(f"ALTER TABLE {ctas} RENAME TO {bucket}.archive.ctas_moved")
    moved = f"{archive}.ctas_moved"
    check(count(spark, f"SELECT count(*) FROM {moved}") == 50, "the table moved across namespaces lost rows")
    check(
        not any(r[1].endswith("ctas") for r in spark.sql(f"SHOW TABLES IN {ns}").collect()),
        "the table moved across namespaces is still listed in its old one",
    )

    # ------------------------------------------------------------------
    step("6. Refusals a client should see clearly")
    expect_failure(
        lambda: spark.sql(f"SHOW NAMESPACES IN lance_badkey.{bucket}").collect(),
        "a catalog with the wrong secret",
        "401", "403", "unauthorized", "forbidden", "denied", "signature", "credential", "auth",
    )
    expect_failure(
        lambda: spark.sql(f"CREATE TABLE {ns}.history_renamed (id BIGINT) USING lance").collect(),
        "creating a table under a name already taken",
        "already exists",
    )
    expect_failure(
        lambda: spark.sql(f"DROP NAMESPACE {ns}").collect(),
        "dropping a namespace that holds tables",
        "not empty",
    )
    expect_failure(
        lambda: spark.sql(f"DROP NAMESPACE {ns} CASCADE").collect(),
        "a cascading namespace drop",
        "cascade", "unsupported", "not supported",
    )
    # The namespace and its tables are all still there after the refusals.
    check(count(spark, f"SELECT count(*) FROM {renamed}") == 5, "a refused drop changed the table")

    # ------------------------------------------------------------------
    step("7. DROP TABLE without PURGE: the table leaves the catalog, the data stays")
    # Spark sends a plain DROP TABLE as a deregister: the catalog forgets the
    # table and the dataset is left where it was, readable by anyone who has
    # its location.
    kept = f"{CATALOG}.{bucket}.kept"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {kept}")
    spark.sql(f"CREATE TABLE {kept}.t (id BIGINT) USING lance")
    spark.sql(f"INSERT INTO {kept}.t VALUES (1), (2)")
    spark.sql(f"DROP TABLE {kept}.t")
    check(
        not spark.sql(f"SHOW TABLES IN {kept}").collect(),
        "a dropped table is still listed",
    )
    expect_failure(lambda: spark.table(f"{kept}.t").count(), "reading a dropped table", "not found", "cannot be found")
    kept_rows = read_location(spark, args, f"s3://{args.bucket}/kept/t").count()
    print(f"direct read after DROP TABLE -> {kept_rows} rows")
    check(kept_rows == 2, f"DROP TABLE without PURGE lost the data: {kept_rows} rows, want 2")
    # The namespace still holds that dataset, so it cannot be dropped under it.
    # This pins today's behavior: the data a deregister keeps also keeps its
    # namespace, rather than being orphaned outside any namespace.
    expect_failure(
        lambda: spark.sql(f"DROP NAMESPACE {kept}").collect(),
        "dropping a namespace that still holds a deregistered table's data",
        "not empty",
    )

    # ------------------------------------------------------------------
    step("8. DROP TABLE PURGE: the data goes too, and then the namespace can")
    purged = f"{CATALOG}.{bucket}.purged"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {purged}")
    spark.sql(f"CREATE TABLE {purged}.t (id BIGINT) USING lance")
    spark.sql(f"INSERT INTO {purged}.t VALUES (1), (2), (3)")
    spark.sql(f"DROP TABLE {purged}.t PURGE")
    check(not spark.sql(f"SHOW TABLES IN {purged}").collect(), "a purged table is still listed")
    expect_failure(
        lambda: read_location(spark, args, f"s3://{args.bucket}/purged/t").count(),
        "reading a purged table's location",
        "not found", "cannot be found", "does not exist",
    )
    spark.sql(f"DROP NAMESPACE {purged}")
    namespaces = [row[0] for row in spark.sql(f"SHOW NAMESPACES IN {CATALOG}.{bucket}").collect()]
    print(f"SHOW NAMESPACES after the drop -> {namespaces}")
    check(not any(n.endswith("purged") for n in namespaces), f"the dropped namespace is still listed: {namespaces}")
    # And a name that was purged can be used again from scratch.
    spark.sql(f"CREATE NAMESPACE {purged}")
    spark.sql(f"CREATE TABLE {purged}.t (id BIGINT) USING lance")
    check(count(spark, f"SELECT count(*) FROM {purged}.t") == 0, "a re-created table is not empty")

    spark.stop()
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
