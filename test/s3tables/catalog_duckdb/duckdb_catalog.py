#!/usr/bin/env python3
"""Use the SeaweedFS Iceberg REST catalog from DuckDB the way S3 Tables users do.

A: connecting - OAuth2 client credentials, and the ARN with
   ENDPOINT_TYPE s3_tables that AWS documents, which signs with SigV4; and wrong
   keys of either kind refused promptly.
B: DDL - every DuckDB type Iceberg can hold, ALTER TABLE, DROP.
C: DML and snapshots - inserts, CTAS, DELETE and UPDATE, then time travel to
   each snapshot.
D: another engine - pyiceberg writes a partitioned, evolved table that DuckDB
   reads, prunes, and writes back into, and pyiceberg reads what DuckDB wrote.

Everything it prints is a step line, then PASS, or a line starting with FAIL.
"""

import datetime
import decimal
import re
import sys
import time
import uuid

import duckdb
import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform
from pyiceberg.types import DoubleType, LongType, NestedField, StringType, TimestampType

from duckdb_common import (
    NAMESPACE,
    StepFailed,
    check,
    check_lineage,
    duck,
    iceberg,
    main,
    run_parallel,
    table_ref,
)

# The account the harness creates table buckets under, so the ARN resolves.
ACCOUNT = "000000000000"
# A refused credential has to come back promptly, not after a client timeout.
REFUSAL_SECONDS = 30


def duck_arn(cfg, secret_key=None):
    """Attaches by ARN with ENDPOINT_TYPE s3_tables, as AWS documents for S3
    Tables, pointed at this catalog. DuckDB then signs with SigV4 from its S3
    secret rather than asking for an OAuth token."""
    con = duckdb.connect()
    con.execute("LOAD httpfs")
    con.execute("LOAD iceberg")
    con.execute(
        f"""CREATE SECRET s3 (
            TYPE S3,
            KEY_ID '{cfg["access_key"]}',
            SECRET '{secret_key or cfg["secret_key"]}',
            ENDPOINT '{cfg["s3_host"]}',
            REGION 'us-east-1',
            URL_STYLE 'path',
            USE_SSL false
        )"""
    )
    arn = f"arn:aws:s3tables:us-east-1:{ACCOUNT}:bucket/{cfg['bucket']}"
    con.execute(
        f"""ATTACH '{arn}' AS arn (
            TYPE ICEBERG,
            ENDPOINT_TYPE s3_tables,
            ENDPOINT '{cfg["catalog_url"]}'
        )"""
    )
    return con


def rows(con, sql):
    return con.execute(sql).fetchall()


def listed(con, catalog="cat"):
    return {
        name
        for database, schema, name in rows(con, "SELECT database, schema, name FROM (SHOW ALL TABLES)")
        if database == catalog and schema == NAMESPACE
    }


def expect_error(fn, *needles):
    """Runs fn, which must fail with a message holding one of the needles."""
    try:
        fn()
    except Exception as err:  # noqa: BLE001 - the failure is the point
        message = " ".join(str(err).split())
        lowered = message.lower()
        hits = [lowered.find(n.lower()) for n in needles if n.lower() in lowered]
        check(hits, f"failed, but not with any of {needles}: {message[:300]}")
        # The part of a long error that says why, rather than its first line.
        at = min(hits)
        return message[max(0, at - 60):at + 60]
    raise StepFailed(f"succeeded, but should have failed with one of {needles}")


# A: connecting


def a1_oauth(cfg, notes):
    con = duck(cfg)
    con.execute(f"CREATE TABLE {table_ref('a1')} (id BIGINT)")
    con.execute(f"INSERT INTO {table_ref('a1')} VALUES (1), (2), (3)")
    check("a1" in listed(con), f"SHOW ALL TABLES does not list a1: {listed(con)}")
    count = rows(con, f"SELECT count(*) FROM {table_ref('a1')}")[0][0]
    check(count == 3, f"read {count} rows, want 3")
    con.close()
    names = [ident[-1] for ident in iceberg(cfg).list_tables(NAMESPACE)]
    check("a1" in names, f"pyiceberg does not list a1: {names}")
    return "token from /v1/oauth/tokens; listed, written and read"


def a2_sigv4_arn(cfg, notes):
    con = duck_arn(cfg)
    con.execute(f"CREATE TABLE arn.{NAMESPACE}.a2 (id BIGINT, v VARCHAR)")
    con.execute(f"INSERT INTO arn.{NAMESPACE}.a2 VALUES (1, 'signed'), (2, 'too')")
    got = rows(con, f"SELECT id, v FROM arn.{NAMESPACE}.a2 ORDER BY id")
    check(got == [(1, "signed"), (2, "too")], f"read back {got}")
    check("a2" in listed(con, "arn"), "SHOW ALL TABLES over the ARN does not list a2")
    con.close()

    # The same table through the OAuth door: one catalog, two ways in.
    oauth = duck(cfg)
    got = rows(oauth, f"SELECT id, v FROM {table_ref('a2')} ORDER BY id")
    oauth.close()
    check(got == [(1, "signed"), (2, "too")], f"the OAuth connection reads {got}")

    # A custom endpoint cannot take AUTHORIZATION_TYPE 'sigv4' on its own:
    # DuckDB derives the signing service from an AWS host name. Recorded, as
    # it is DuckDB's limit and the ARN form above is the documented one.
    plain = duckdb.connect()
    plain.execute("LOAD httpfs; LOAD iceberg")
    try:
        plain.execute(
            f"ATTACH 's3://{cfg['bucket']}' AS sig (TYPE ICEBERG, ENDPOINT '{cfg['catalog_url']}', AUTHORIZATION_TYPE 'sigv4')"
        )
        note = "AUTHORIZATION_TYPE 'sigv4' also attaches"
    except Exception as err:  # noqa: BLE001
        note = f"AUTHORIZATION_TYPE 'sigv4' on a custom host: {str(err).splitlines()[0][:120]}"
    notes["sigv4_custom_host"] = note
    return "ARN + ENDPOINT_TYPE s3_tables, signed with SigV4: created, written, listed, read; the same rows over OAuth"


def refused_credentials(cfg):
    """Tries each wrong credential; returns how each was refused and how fast."""
    out = {}

    started = time.time()
    con = duckdb.connect()
    con.execute("LOAD httpfs; LOAD iceberg")
    out["oauth"] = (
        expect_error(
            lambda: con.execute(
                f"CREATE SECRET bad (TYPE ICEBERG, ENDPOINT '{cfg['catalog_url']}', CLIENT_ID '{cfg['access_key']}', CLIENT_SECRET 'wrong')"
            ),
            "401",
            "unauthorized",
            "invalid_client",
        ),
        time.time() - started,
    )

    started = time.time()
    bad = duck_arn(cfg, secret_key="wrong")
    out["sigv4 read"] = (
        expect_error(lambda: bad.execute(f"SELECT count(*) FROM arn.{NAMESPACE}.a1").fetchall(), "403", "forbidden", "signature"),
        time.time() - started,
    )
    started = time.time()
    out["sigv4 create"] = (
        expect_error(lambda: bad.execute(f"CREATE TABLE arn.{NAMESPACE}.a3_denied (id BIGINT)"), "403", "forbidden", "signature"),
        time.time() - started,
    )
    return out


def a3_refused(cfg, notes):
    # In a child process with a deadline, so a client stuck retrying a refusal
    # fails the step instead of hanging the suite.
    (result,) = run_parallel([(refused_credentials, (cfg,))], timeout=REFUSAL_SECONDS * 3)
    for kind, (message, seconds) in result.items():
        check(seconds < REFUSAL_SECONDS, f"{kind}: refused only after {seconds:.0f}s")
    names = [ident[-1] for ident in iceberg(cfg).list_tables(NAMESPACE)]
    check("a3_denied" not in names, "a CREATE TABLE refused with 403 left a table behind")
    return "; ".join(f"{kind}: {message[:90]} ({seconds:.1f}s)" for kind, (message, seconds) in result.items())


# B: DDL

TYPES = [
    ("i", "INTEGER", "1", 1, "int"),
    ("b", "BIGINT", "9007199254740993", 9007199254740993, "long"),
    ("d", "DECIMAL(10,2)", "12345.67", decimal.Decimal("12345.67"), "decimal(10, 2)"),
    ("dt", "DATE", "DATE '2026-12-12'", datetime.date(2026, 12, 12), "date"),
    ("ts", "TIMESTAMP", "TIMESTAMP '2026-12-12 10:11:12.123456'", datetime.datetime(2026, 12, 12, 10, 11, 12, 123456), "timestamp"),
    ("tstz", "TIMESTAMPTZ", "TIMESTAMPTZ '2026-12-12 10:11:12+00'", datetime.datetime(2026, 12, 12, 10, 11, 12, tzinfo=datetime.timezone.utc), "timestamptz"),
    ("s", "VARCHAR", "'xin chào'", "xin chào", "string"),
    ("f", "BOOLEAN", "true", True, "boolean"),
    ("dbl", "DOUBLE", "1.5", 1.5, "double"),
    ("fl", "FLOAT", "2.5", 2.5, "float"),
    ("l", "INTEGER[]", "[1, 2, 3]", [1, 2, 3], "list<int>"),
    ("st", "STRUCT(a INTEGER, b VARCHAR)", "{'a': 1, 'b': 'z'}", {"a": 1, "b": "z"}, "struct<"),
    ("m", "MAP(VARCHAR, INTEGER)", "MAP {'k': 7}", {"k": 7}, "map<string, int>"),
    ("u", "UUID", "'6ba7b810-9dad-11d1-80b4-00c04fd430c8'", uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8"), "uuid"),
    ("bl", "BLOB", "'\\xAA\\xBB'::BLOB", b"\xaa\xbb", "binary"),
    ("t", "TIME", "TIME '01:02:03'", datetime.time(1, 2, 3), "time"),
]


def normalized(column, value):
    """pyarrow and DuckDB hand some types back in different shapes."""
    if value is None:
        return None
    if column == "m" and isinstance(value, list):
        return dict(value)
    if column == "u" and isinstance(value, (bytes, bytearray)):
        return uuid.UUID(bytes=bytes(value))
    if column == "tstz" and value.tzinfo is not None:
        return value.astimezone(datetime.timezone.utc)
    return value


def b1_types(cfg, notes):
    con = duck(cfg)
    columns = ", ".join(f"{c} {t}" for c, t, _, _, _ in TYPES)
    con.execute(f"CREATE TABLE {table_ref('b1')} ({columns})")
    con.execute(f"INSERT INTO {table_ref('b1')} VALUES ({', '.join(lit for _, _, lit, _, _ in TYPES)})")
    con.execute(f"INSERT INTO {table_ref('b1')} VALUES ({', '.join('NULL' for _ in TYPES)})")
    got = rows(con, f"SELECT * FROM {table_ref('b1')} ORDER BY i NULLS LAST")
    con.close()
    check(len(got) == 2, f"read {len(got)} rows, want 2")
    for (column, _, _, want, _), value in zip(TYPES, got[0]):
        check(normalized(column, value) == want, f"DuckDB read {column} back as {value!r}, want {want!r}")
    check(all(v is None for v in got[1]), f"the NULL row came back as {got[1]}")

    tbl = iceberg(cfg).load_table((NAMESPACE, "b1"))
    fields = {f.name: str(f.field_type) for f in tbl.schema().fields}
    for column, _, _, _, iceberg_type in TYPES:
        check(fields.get(column, "").startswith(iceberg_type), f"{column} is stored as {fields.get(column)}, want {iceberg_type}")
    data = tbl.scan().to_arrow().to_pylist()
    first = next(r for r in data if r["i"] == 1)
    for column, _, _, want, _ in TYPES:
        check(normalized(column, first[column]) == want, f"pyiceberg reads {column} as {first[column]!r}, want {want!r}")
    return f"{len(TYPES)} types round-trip through DuckDB and pyiceberg, NULLs included"


def b2_alter(cfg, notes):
    con = duck(cfg)
    t = table_ref("b2")
    con.execute(f"CREATE TABLE {t} (id BIGINT, name VARCHAR, drop_me INTEGER)")
    con.execute(f"INSERT INTO {t} VALUES (1, 'one', 10), (2, 'two', 20)")
    con.execute(f"ALTER TABLE {t} ADD COLUMN extra VARCHAR")
    con.execute(f"ALTER TABLE {t} RENAME COLUMN name TO full_name")
    con.execute(f"ALTER TABLE {t} DROP COLUMN drop_me")
    con.execute(f"INSERT INTO {t} (id, full_name, extra) VALUES (3, 'three', 'x')")
    con.execute(f"ALTER TABLE {t} RENAME TO b2_renamed")
    renamed = table_ref("b2_renamed")
    columns = [r[0] for r in rows(con, f"DESCRIBE {renamed}")]
    check(columns == ["id", "full_name", "extra"], f"columns are {columns}")
    got = rows(con, f"SELECT * FROM {renamed} ORDER BY id")
    want = [(1, "one", None), (2, "two", None), (3, "three", "x")]
    check(got == want, f"read {got}, want {want}")
    names = listed(con)
    check("b2_renamed" in names and "b2" not in names, f"after RENAME the listing is {sorted(names)}")
    con.close()

    catalog = iceberg(cfg)
    check(not catalog.table_exists((NAMESPACE, "b2")), "pyiceberg still finds b2 after the rename")
    tbl = catalog.load_table((NAMESPACE, "b2_renamed"))
    check([f.name for f in tbl.schema().fields] == columns, f"pyiceberg sees columns {[f.name for f in tbl.schema().fields]}")
    data = sorted(tuple(r.values()) for r in tbl.scan().to_arrow().to_pylist())
    check(data == want, f"pyiceberg reads {data}")
    return "ADD, RENAME and DROP COLUMN, RENAME TO: old rows kept, both engines agree"


def b3_drop(cfg, notes):
    con = duck(cfg)
    t = table_ref("b3")
    con.execute(f"CREATE TABLE {t} (id BIGINT)")
    con.execute(f"INSERT INTO {t} VALUES (1)")
    con.execute(f"DROP TABLE {t}")
    check("b3" not in listed(con), "a dropped table is still listed")
    expect_error(lambda: con.execute(f"SELECT * FROM {t}").fetchall(), "does not exist", "not found")
    check(not iceberg(cfg).table_exists((NAMESPACE, "b3")), "pyiceberg still finds the dropped table")
    con.execute(f"CREATE TABLE {t} (id BIGINT)")
    check(rows(con, f"SELECT count(*) FROM {t}")[0][0] == 0, "a table created under a dropped name has rows")

    con.execute("CREATE SCHEMA cat.b3ns")
    con.execute("CREATE TABLE cat.b3ns.keep (id BIGINT)")
    refusal = expect_error(lambda: con.execute("DROP SCHEMA cat.b3ns"), "not empty", "409")
    con.execute("DROP TABLE cat.b3ns.keep")
    con.execute("DROP SCHEMA cat.b3ns")
    con.close()
    namespaces = [ns[-1] for ns in iceberg(cfg).list_namespaces()]
    check("b3ns" not in namespaces, f"the dropped schema is still there: {namespaces}")
    return f"DROP TABLE removes and frees the name; DROP SCHEMA refused while not empty ({refusal[:80]}), then dropped"


# C: DML and snapshots


def snapshots(con, name):
    return rows(
        con,
        f"SELECT sequence_number, snapshot_id, timestamp_ms, operation FROM iceberg_snapshots({table_ref(name)}) ORDER BY sequence_number",
    )


def c1_insert_ctas(cfg, notes):
    con = duck(cfg)
    t = table_ref("c1")
    con.execute(f"CREATE TABLE {t} (id BIGINT, v VARCHAR)")
    for batch in range(3):
        values = ", ".join(f"({batch * 10 + i}, 'b{batch}')" for i in range(10))
        con.execute(f"INSERT INTO {t} VALUES {values}")
    snaps = snapshots(con, "c1")
    check(len(snaps) == 3, f"3 inserts left {len(snaps)} snapshots")
    check(all(op == "append" for *_, op in snaps), f"insert snapshots are {[s[3] for s in snaps]}")
    con.execute(f"CREATE TABLE {table_ref('c1_even')} AS SELECT * FROM {t} WHERE id % 2 = 0")
    even = rows(con, f"SELECT id FROM {table_ref('c1_even')} ORDER BY id")
    con.close()
    check([r[0] for r in even] == list(range(0, 30, 2)), f"CTAS holds {even}")
    check_lineage(cfg, "c1", 30)
    check_lineage(cfg, "c1_even", 15)
    return "3 inserts, 3 append snapshots; CTAS copies its query; pyiceberg agrees on both"


def c2_delete_update(cfg, notes):
    con = duck(cfg)
    t = table_ref("c2")
    con.execute(f"CREATE TABLE {t} (id BIGINT, v VARCHAR)")
    con.execute(f"INSERT INTO {t} SELECT i, 'v' FROM range(100) r(i)")
    con.execute(f"DELETE FROM {t} WHERE id < 10")
    con.execute(f"UPDATE {t} SET v = 'x' WHERE id BETWEEN 50 AND 59")
    con.execute(f"DELETE FROM {t} WHERE v = 'x' AND id % 2 = 0")
    got = rows(con, f"SELECT id, v FROM {t} ORDER BY id")
    ops = [s[3] for s in snapshots(con, "c2")]
    con.close()
    want = [(i, "x" if 50 <= i <= 59 else "v") for i in range(10, 100) if not (50 <= i <= 59 and i % 2 == 0)]
    check(got == want, f"DuckDB reads {len(got)} rows, want {len(want)}")
    data = sorted((r["id"], r["v"]) for r in iceberg(cfg).load_table((NAMESPACE, "c2")).scan().to_arrow().to_pylist())
    check(data == want, f"pyiceberg reads {len(data)} rows, want {len(want)}: the delete files do not agree")
    check_lineage(cfg, "c2", len(want))
    return f"DELETE, UPDATE, DELETE of updated rows: {len(want)} rows in both engines; snapshots {ops}"


def c3_time_travel(cfg, notes):
    con = duck(cfg)
    t = table_ref("c3")
    con.execute(f"CREATE TABLE {t} (id BIGINT, v VARCHAR)")
    statements = [
        f"INSERT INTO {t} VALUES (1, 'a'), (2, 'b')",
        f"INSERT INTO {t} VALUES (3, 'c')",
        f"DELETE FROM {t} WHERE id = 2",
        f"UPDATE {t} SET v = 'cc' WHERE id = 3",
    ]
    states = []
    for sql in statements:
        con.execute(sql)
        snap = snapshots(con, "c3")[-1]
        states.append((snap[1], snap[2], rows(con, f"SELECT id, v FROM {t} ORDER BY id")))
        # Snapshot timestamps are in milliseconds; keep them apart, so a
        # timestamp names exactly one snapshot.
        time.sleep(0.05)
    for snapshot_id, ts, want in states:
        got = rows(con, f"SELECT id, v FROM {t} AT (VERSION => {snapshot_id}) ORDER BY id")
        check(got == want, f"AT VERSION {snapshot_id} reads {got}, want {want}")
        got = rows(con, f"SELECT id, v FROM {t} AT (TIMESTAMP => TIMESTAMP '{ts}') ORDER BY id")
        check(got == want, f"AT TIMESTAMP {ts} reads {got}, want {want}")
    expect_error(lambda: con.execute(f"SELECT * FROM {t} AT (VERSION => 42)").fetchall(), "could not find snapshot")
    expect_error(lambda: con.execute(f"SELECT * FROM {t} AT (TIMESTAMP => TIMESTAMP '2000-01-01')").fetchall(), "could not find snapshot")
    con.close()
    return f"each of {len(states)} snapshots read back by VERSION and by TIMESTAMP; unknown ones refused"


# D: another engine


def d_rows(lo, hi):
    ids = list(range(lo, hi))
    return pa.table(
        {
            "id": pa.array(ids, pa.int64()),
            "category": [f"c{i % 3}" for i in ids],
            "ts": [datetime.datetime(2026, 12, 1 + i % 5, 12, 0) for i in ids],
            "amount": [i * 1.5 for i in ids],
        }
    )


def seed_d1(cfg):
    """Writes d1 with pyiceberg, unless an earlier step already did."""
    catalog = iceberg(cfg)
    if catalog.table_exists((NAMESPACE, "d1")):
        return catalog
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "category", StringType(), required=False),
        NestedField(3, "ts", TimestampType(), required=False),
        NestedField(4, "amount", DoubleType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(2, 1000, IdentityTransform(), "category"),
        PartitionField(3, 1001, DayTransform(), "ts_day"),
        PartitionField(1, 1002, BucketTransform(4), "id_bucket"),
    )
    tbl = catalog.create_table((NAMESPACE, "d1"), schema=schema, partition_spec=spec)
    tbl.append(d_rows(0, 300))
    tbl.append(d_rows(300, 600))
    with tbl.update_schema() as update:
        update.add_column("note", StringType())
        update.rename_column("amount", "price")
    tbl = catalog.load_table((NAMESPACE, "d1"))
    tbl.append(
        pa.table(
            {
                "id": pa.array([600, 601], pa.int64()),
                "category": ["c0", "c1"],
                "ts": [datetime.datetime(2026, 12, 3, 1)] * 2,
                "price": [1.0, 2.0],
                "note": ["n600", "n601"],
            }
        )
    )
    tbl.delete("id < 50")
    return catalog


def d1_pyiceberg_writes(cfg, notes):
    catalog = seed_d1(cfg)
    want = sorted(tuple(r.values()) for r in catalog.load_table((NAMESPACE, "d1")).scan().to_arrow().to_pylist())
    con = duck(cfg)
    columns = [r[0] for r in rows(con, f"DESCRIBE {table_ref('d1')}")]
    got = sorted(rows(con, f"SELECT id, category, ts, price, note FROM {table_ref('d1')}"))
    con.close()
    check(columns == ["id", "category", "ts", "price", "note"], f"DuckDB sees columns {columns}")
    check(len(want) == 552, f"pyiceberg reads {len(want)} rows, want 552")
    check(got == want, f"DuckDB reads {len(got)} rows that differ from pyiceberg's {len(want)}")
    return "partitioned by identity, day and bucket; renamed and added columns; pyiceberg's deletes: DuckDB reads all 552 rows identically"


def files_read(con, sql):
    plan = rows(con, "EXPLAIN ANALYZE " + sql)[0][1]
    found = re.findall(r"Total Files Read: (\d+)", plan)
    check(found, f"EXPLAIN ANALYZE reports no file count for {sql}")
    return int(found[0])


def d2_pruning(cfg, notes):
    seed_d1(cfg)
    con = duck(cfg)
    t = table_ref("d1")
    tbl = iceberg(cfg).load_table((NAMESPACE, "d1"))
    total = files_read(con, f"SELECT sum(price) FROM {t}")
    report = []
    for label, where, row_filter in [
        ("identity", "category = 'c1'", "category == 'c1'"),
        ("day", "ts >= TIMESTAMP '2026-12-02' AND ts < TIMESTAMP '2026-12-03'", "ts >= '2026-12-02T00:00:00' and ts < '2026-12-03T00:00:00'"),
        ("bucket", "id = 123", "id == 123"),
    ]:
        read = files_read(con, f"SELECT sum(price) FROM {t} WHERE {where}")
        got = rows(con, f"SELECT count(*), sum(price) FROM {t} WHERE {where}")[0]
        expected = tbl.scan(row_filter=row_filter, selected_fields=("price",)).to_arrow()
        want = (expected.num_rows, sum(expected.column("price").to_pylist()) if expected.num_rows else None)
        check(got == want, f"{label}: DuckDB returns {got}, pyiceberg {want}")
        check(read < total, f"{label}: read {read} of {total} files, no pruning")
        report.append(f"{label} {read}/{total}")
    con.close()
    return "files read: " + ", ".join(report) + "; results match pyiceberg"


def d3_duckdb_writes_back(cfg, notes):
    seed_d1(cfg)
    con = duck(cfg)
    t = table_ref("d1")
    con.execute(f"INSERT INTO {t} (id, category, ts, price, note) VALUES (700, 'c2', TIMESTAMP '2026-12-04 05:00', 7.0, 'duck')")
    con.execute(f"DELETE FROM {t} WHERE id BETWEEN 100 AND 109")
    con.execute(f"UPDATE {t} SET note = 'upd' WHERE id = 200")
    got = sorted(rows(con, f"SELECT id, category, ts, price, note FROM {t}"))
    con.close()

    tbl = iceberg(cfg).load_table((NAMESPACE, "d1"))
    data = sorted(tuple(r.values()) for r in tbl.scan().to_arrow().to_pylist())
    check(data == got, f"pyiceberg reads {len(data)} rows, DuckDB {len(got)}")
    ids = {r[0] for r in data}
    check(700 in ids and not ids & set(range(100, 110)), "DuckDB's insert or delete is not what pyiceberg reads")
    check(next(r[4] for r in data if r[0] == 200) == "upd", "DuckDB's update is not what pyiceberg reads")

    # The file DuckDB wrote must sit in the partition the spec gives the row.
    files = list(tbl.scan(row_filter="id == 700").plan_files())
    check(len(files) == 1, f"row 700 is in {len(files)} files")
    partition = files[0].file.partition
    actual = [partition[i] for i in range(3)]
    day = (datetime.date(2026, 12, 4) - datetime.date(1970, 1, 1)).days
    bucket = BucketTransform(4).transform(LongType())(700)
    check(actual == ["c2", day, bucket], f"DuckDB filed row 700 under {actual}, want ['c2', {day}, {bucket}]")
    return f"insert, delete, update into the partitioned table; pyiceberg reads the same {len(data)} rows; the new file is in partition {actual}"


SCENARIOS = [
    ("A1 OAuth2 client credentials", a1_oauth),
    ("A2 SigV4 by ARN", a2_sigv4_arn),
    ("A3 wrong credentials refused", a3_refused),
    ("B1 types", b1_types),
    ("B2 ALTER TABLE", b2_alter),
    ("B3 DROP", b3_drop),
    ("C1 INSERT and CTAS", c1_insert_ctas),
    ("C2 DELETE and UPDATE", c2_delete_update),
    ("C3 time travel", c3_time_travel),
    ("D1 pyiceberg writes, DuckDB reads", d1_pyiceberg_writes),
    ("D2 partition pruning", d2_pruning),
    ("D3 DuckDB writes, pyiceberg reads", d3_duckdb_writes_back),
]


if __name__ == "__main__":
    sys.exit(main(__doc__, SCENARIOS))
