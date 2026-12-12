#!/usr/bin/env python3
"""Drive the SeaweedFS Iceberg REST catalog with DuckDB, many writers at once.

The catalog commits by compare-and-swap and retries a lost race itself, which
is only safe when the client's requirements pin the snapshot it built on. Each
scenario here races real DuckDB processes (and pyiceberg, where a second engine
matters) against one table and checks what a lost race must never do: lose a
row, duplicate one, resurrect a deleted one, or leave half a transaction.

Every writer records a statement in its ledger only once DuckDB reported it
committed, so the table's final contents are known exactly. A statement that
lost its race may fail - DuckDB does not have to retry - but only with a commit
conflict, and without leaving anything behind.

Everything it prints is a step line, then PASS, or a line starting with FAIL.
A SUMMARY line carries the conflicts surfaced to DuckDB users, which the Go
harness sets against the 409s the catalog answered.
"""

import argparse
import json
import multiprocessing as mp
import sys
import time
import traceback
import warnings

warnings.filterwarnings("ignore")

import duckdb
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, LongType, NestedField, StringType

NAMESPACE = "conc"
JOIN_TIMEOUT = 300


class StepFailed(Exception):
    pass


class Unsupported(Exception):
    """DuckDB refused the statement itself; nothing reached the catalog."""


def check(condition, message):
    if not condition:
        raise StepFailed(message)


# Connections. Each process opens its own: these are separate clients, which is
# the whole point.


def duck(cfg):
    con = duckdb.connect()
    con.execute("LOAD httpfs")
    con.execute("LOAD iceberg")
    con.execute(
        f"""CREATE SECRET ice (
            TYPE ICEBERG,
            ENDPOINT '{cfg["catalog_url"]}',
            CLIENT_ID '{cfg["access_key"]}',
            CLIENT_SECRET '{cfg["secret_key"]}'
        )"""
    )
    con.execute(
        f"""CREATE SECRET s3 (
            TYPE S3,
            KEY_ID '{cfg["access_key"]}',
            SECRET '{cfg["secret_key"]}',
            ENDPOINT '{cfg["s3_host"]}',
            REGION 'us-east-1',
            URL_STYLE 'path',
            USE_SSL false
        )"""
    )
    con.execute(
        f"""ATTACH 's3://{cfg["bucket"]}' AS cat (
            TYPE ICEBERG,
            SECRET ice,
            ENDPOINT '{cfg["catalog_url"]}',
            READ_ONLY false
        )"""
    )
    return con


def iceberg(cfg):
    return load_catalog(
        "rest",
        **{
            "type": "rest",
            "uri": cfg["catalog_url"],
            "warehouse": f"s3://{cfg['bucket']}/",
            "prefix": cfg["bucket"],
            "credential": f"{cfg['access_key']}:{cfg['secret_key']}",
            "s3.endpoint": cfg["s3_url"],
            "s3.access-key-id": cfg["access_key"],
            "s3.secret-access-key": cfg["secret_key"],
            "s3.region": "us-east-1",
        },
    )


def table_ref(name):
    return f"cat.{NAMESPACE}.{name}"


# Outcomes. A lost race may surface as an error, but only as a conflict.

# "changed incompatibly" is DuckDB giving up its own retry after a 409. Which
# status the catalog answered is the recorder's to judge, not this list's.
CONFLICT_MARKERS = (
    "409", "commitfailed", "commit failed", "requirement failed", "conflict",
    "changed incompatibly",
)
UNSUPPORTED_MARKERS = ("not implemented", "not supported", "unsupported", "not yet supported")


def classify(err):
    message = str(err)
    lowered = message.lower()
    if isinstance(err, CommitFailedException) or any(m in lowered for m in CONFLICT_MARKERS):
        return "conflict", message
    if any(m in lowered for m in UNSUPPORTED_MARKERS):
        return "unsupported", message
    return "error", message


def attempt(fn):
    """Runs one statement and reports how it ended, never raising."""
    try:
        fn()
        return {"ok": True, "kind": "ok", "message": ""}
    except Exception as err:  # noqa: BLE001 - the outcome is the data
        kind, message = classify(err)
        return {"ok": False, "kind": kind, "message": message.splitlines()[0][:300]}


def run_parallel(targets):
    """Starts one process per (function, args), returns their results in order.

    Spawned, not forked: a forked child would inherit DuckDB's threads.
    """
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = []
    for index, (fn, args) in enumerate(targets):
        p = ctx.Process(target=_run_child, args=(queue, index, fn, args))
        p.start()
        procs.append(p)
    results = {}
    deadline = time.time() + JOIN_TIMEOUT
    while len(results) < len(procs):
        remaining = deadline - time.time()
        check(remaining > 0, f"{len(procs) - len(results)} processes did not finish in {JOIN_TIMEOUT}s")
        try:
            index, ok, payload = queue.get(timeout=remaining)
        except Exception:  # noqa: BLE001 - queue.Empty
            continue
        if not ok:
            raise StepFailed(f"process {index} crashed: {payload}")
        results[index] = payload
    for p in procs:
        p.join(10)
    return [results[i] for i in range(len(procs))]


def _run_child(queue, index, fn, args):
    try:
        queue.put((index, True, fn(*args)))
    except Exception:  # noqa: BLE001 - report the crash to the parent
        queue.put((index, False, traceback.format_exc()[-1500:]))


def ctx_barrier(parties):
    return mp.get_context("spawn").Barrier(parties, timeout=JOIN_TIMEOUT)


def tally(ledgers, scenario, notes):
    """Fails on any outcome that is not a commit or a conflict."""
    conflicts = unsupported = 0
    for ledger in ledgers:
        for entry in ledger:
            if entry["kind"] == "conflict":
                conflicts += 1
            elif entry["kind"] == "unsupported":
                unsupported += 1
            elif entry["kind"] == "error":
                raise StepFailed(f"{scenario}: a racing statement failed with something other than a conflict: {entry['message']}")
    notes["surfaced_conflicts"] += conflicts
    sample = next((e["message"] for l in ledgers for e in l if e["kind"] == "conflict"), None)
    if sample:
        notes.setdefault("conflict_samples", {})[scenario] = sample
    return conflicts, unsupported


def ids_in(cfg, name, where=""):
    con = duck(cfg)
    rows = con.execute(f"SELECT id FROM {table_ref(name)} {where}").fetchall()
    con.close()
    return [r[0] for r in rows]


def lineage(cfg, name):
    """The current snapshot's ancestry, and every snapshot the log knows."""
    tbl = iceberg(cfg).load_table((NAMESPACE, name))
    meta = tbl.metadata
    by_id = {s.snapshot_id: s for s in meta.snapshots}
    chain = []
    current = meta.current_snapshot_id
    while current is not None:
        snap = by_id.get(current)
        check(snap is not None, f"{name}: snapshot {current} is in the ancestry but not in the table")
        chain.append(snap)
        current = snap.parent_snapshot_id
    logged = [entry.snapshot_id for entry in meta.snapshot_log]
    return chain, logged, tbl


def check_lineage(cfg, name, expected_rows):
    chain, logged, tbl = lineage(cfg, name)
    on_chain = {s.snapshot_id for s in chain}
    orphaned = [sid for sid in logged if sid not in on_chain]
    # A snapshot the log recorded as current but the current snapshot does not
    # descend from is a commit some later commit built around: a lost update.
    check(not orphaned, f"{name}: snapshots {orphaned} were current once and are no longer in the ancestry")
    props = chain[0].summary.additional_properties if chain else {}
    # total-records counts rows in data files; a merge-on-read DELETE or UPDATE
    # leaves the old rows there and adds position deletes against them.
    records = int(props.get("total-records", 0))
    position_deletes = int(props.get("total-position-deletes", 0))
    if int(props.get("total-equality-deletes", 0)) == 0:
        live = records - position_deletes
        check(live == expected_rows, f"{name}: the current snapshot says {records} records less {position_deletes} position deletes = {live}, the table has {expected_rows}")
    scanned = tbl.scan(selected_fields=("id",)).to_arrow().num_rows
    check(scanned == expected_rows, f"{name}: pyiceberg reads {scanned} rows, DuckDB {expected_rows}")
    return len(chain)


# Writers. Module level so spawned processes can import them.


def duck_inserter(cfg, name, writer, rounds, rows, barrier, columns="id, writer, round", yield_odd=0.0):
    con = duck(cfg)
    ledger = []
    for r in range(rounds):
        ids = [writer * 1_000_000 + r * 1000 + j for j in range(rows)]
        width = len(columns.split(","))
        values = ", ".join("(" + ", ".join(str(v) for v in (i, writer, r)[:width]) + ")" for i in ids)
        barrier.wait()
        if r % 2 and yield_odd:
            # Lets a slower statement commit first in odd rounds, so a race
            # is sometimes won by the side that would otherwise always lose.
            time.sleep(yield_odd)
        outcome = attempt(lambda: con.execute(f"INSERT INTO {table_ref(name)} ({columns}) VALUES {values}"))
        outcome.update(round=r, ids=ids if outcome["ok"] else [])
        ledger.append(outcome)
    con.close()
    return ledger


def iceberg_appender(cfg, name, writer, rounds, rows, barrier):
    catalog = iceberg(cfg)
    ledger = []
    schema = pa.schema([("id", pa.int64()), ("writer", pa.int32()), ("round", pa.int32())])
    for r in range(rounds):
        ids = [writer * 1_000_000 + r * 1000 + j for j in range(rows)]
        data = pa.table({"id": ids, "writer": [writer] * rows, "round": [r] * rows}, schema=schema)
        barrier.wait()
        outcome = attempt(lambda: catalog.load_table((NAMESPACE, name)).append(data))
        outcome.update(round=r, ids=ids if outcome["ok"] else [])
        ledger.append(outcome)
    return ledger


def duck_mutator(cfg, name, ops, barrier):
    con = duck(cfg)
    ledger = []
    for r, (label, sql) in enumerate(ops):
        barrier.wait()
        outcome = attempt(lambda: con.execute(sql.format(t=table_ref(name))))
        outcome.update(round=r, op=label)
        ledger.append(outcome)
    con.close()
    return ledger


def schema_evolver(cfg, name, plan, barrier):
    catalog = iceberg(cfg)
    ledger = []
    for r in range(len(plan)):
        barrier.wait()
        column = plan[r]
        if column is None:
            ledger.append({"ok": True, "kind": "ok", "message": "", "round": r, "column": None})
            continue

        def evolve():
            with catalog.load_table((NAMESPACE, name)).update_schema() as update:
                update.add_column(column, StringType())

        outcome = attempt(evolve)
        outcome.update(round=r, column=column)
        ledger.append(outcome)
    return ledger


def duck_reader(cfg, name, stop, step):
    con = duck(cfg)
    seen, errors, last = [], [], -1
    while not stop.is_set():
        try:
            count = con.execute(f"SELECT count(*) FROM {table_ref(name)}").fetchone()[0]
        except Exception as err:  # noqa: BLE001
            errors.append(str(err).splitlines()[0][:300])
            if len(errors) >= 5:
                break
            continue
        if count != last:
            seen.append(count)
            last = count
    con.close()
    return {"seen": seen, "errors": errors, "step": step}


def duck_transaction(cfg, first, second, rounds, barrier):
    """Writes the same id to two tables in one transaction, round after round."""
    con = duck(cfg)
    ledger = []
    for r in range(rounds):
        barrier.wait()

        def both():
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute(f"INSERT INTO {table_ref(first)} (id) VALUES ({r})")
                con.execute(f"INSERT INTO {table_ref(second)} (id) VALUES ({r})")
                con.execute("COMMIT")
            except Exception:
                try:
                    con.execute("ROLLBACK")
                except Exception:  # noqa: BLE001 - already rolled back
                    pass
                raise

        outcome = attempt(both)
        outcome.update(round=r, ids=[r] if outcome["ok"] else [])
        ledger.append(outcome)
    con.close()
    return ledger


def duck_creator(cfg, names, if_not_exists, barrier):
    con = duck(cfg)
    ledger = []
    for name in names:
        barrier.wait()
        clause = "IF NOT EXISTS " if if_not_exists else ""
        outcome = attempt(lambda: con.execute(f"CREATE TABLE {clause}{table_ref(name)} (id BIGINT)"))
        outcome.update(table=name)
        ledger.append(outcome)
    con.close()
    return ledger


# Scenarios


def create_duck_table(cfg, name, columns="id BIGINT, writer INTEGER, round INTEGER"):
    con = duck(cfg)
    con.execute(f"CREATE TABLE {table_ref(name)} ({columns})")
    con.close()


def race_inserts(cfg, name, writers, rounds, rows, notes, scenario):
    barrier = ctx_barrier(writers)
    ledgers = run_parallel([(duck_inserter, (cfg, name, w + 1, rounds, rows, barrier)) for w in range(writers)])
    conflicts, unsupported = tally(ledgers, scenario, notes)
    if unsupported:
        raise Unsupported(next(e["message"] for l in ledgers for e in l if e["kind"] == "unsupported"))
    committed = sorted(i for l in ledgers for e in l for i in e["ids"])
    actual = sorted(ids_in(cfg, name))
    check(len(actual) == len(set(actual)), f"{name}: {len(actual) - len(set(actual))} rows are duplicated")
    missing = set(committed) - set(actual)
    extra = set(actual) - set(committed)
    check(not missing, f"{name}: {len(missing)} committed rows are gone, e.g. {sorted(missing)[:5]}")
    check(not extra, f"{name}: {len(extra)} rows no writer committed, e.g. {sorted(extra)[:5]}")
    snapshots = check_lineage(cfg, name, len(actual))
    successes = sum(1 for l in ledgers for e in l if e["ok"])
    return successes, conflicts, snapshots, len(actual)


def e1_duckdb_writers(cfg, notes):
    writers, rounds, rows = cfg["writers"], cfg["rounds"], 5
    create_duck_table(cfg, "e1")
    ok, conflicts, snapshots, total = race_inserts(cfg, "e1", writers, rounds, rows, notes, "E1")
    detail = f"{writers} writers x {rounds} rounds: {ok} committed, {conflicts} conflicts, {total} rows, {snapshots} snapshots in line"

    # The same race on a format-version 1 table, which has no sequence numbers
    # to catch a snapshot built on a stale parent.
    catalog = iceberg(cfg)
    catalog.create_table(
        (NAMESPACE, "e1_v1"),
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "writer", IntegerType(), required=False),
            NestedField(3, "round", IntegerType(), required=False),
        ),
        properties={"format-version": "1"},
    )
    try:
        ok1, conflicts1, snapshots1, total1 = race_inserts(cfg, "e1_v1", writers, rounds, rows, notes, "E1 v1")
        detail += f"; v1 table: {ok1} committed, {conflicts1} conflicts, {total1} rows"
    except Unsupported as err:
        detail += f"; v1 table: DuckDB does not write it ({err})"
    return detail


def e2_mixed_engines(cfg, notes):
    rounds, rows = cfg["rounds"], 5
    create_duck_table(cfg, "e2")
    barrier = ctx_barrier(4)
    ledgers = run_parallel(
        [
            (duck_inserter, (cfg, "e2", 1, rounds, rows, barrier)),
            (duck_inserter, (cfg, "e2", 2, rounds, rows, barrier)),
            (iceberg_appender, (cfg, "e2", 3, rounds, rows, barrier)),
            (iceberg_appender, (cfg, "e2", 4, rounds, rows, barrier)),
        ]
    )
    # pyiceberg's conflicts are its own; only DuckDB's count as surfaced to
    # DuckDB users.
    duck_notes = {"surfaced_conflicts": 0}
    tally(ledgers[:2], "E2", duck_notes)
    tally(ledgers[2:], "E2 pyiceberg", {"surfaced_conflicts": 0})
    notes["surfaced_conflicts"] += duck_notes["surfaced_conflicts"]
    committed = sorted(i for l in ledgers for e in l for i in e["ids"])
    actual = sorted(ids_in(cfg, "e2"))
    check(actual == committed, f"e2: {len(actual)} rows, want the {len(committed)} committed (missing {sorted(set(committed) - set(actual))[:5]}, extra {sorted(set(actual) - set(committed))[:5]})")
    check_lineage(cfg, "e2", len(actual))
    by_engine = [sum(1 for e in l if e["ok"]) for l in ledgers]
    return f"DuckDB committed {by_engine[0] + by_engine[1]}, pyiceberg {by_engine[2] + by_engine[3]} of {4 * rounds}; {len(actual)} rows, all accounted for"


def e3_mutations(cfg, notes):
    create_duck_table(cfg, "e3", "id BIGINT, writer INTEGER, round INTEGER, v INTEGER")
    con = duck(cfg)
    seed = ", ".join(f"({i}, 0, 0, 0)" for i in range(800))
    con.execute(f"INSERT INTO {table_ref('e3')} (id, writer, round, v) VALUES {seed}")
    con.close()

    # Disjoint ranges, so the expected end state does not depend on the order
    # the catalog serialized them in.
    ops = [
        ("delete [0,200)", "DELETE FROM {t} WHERE id < 200"),
        ("update [200,400)", "UPDATE {t} SET v = 1 WHERE id >= 200 AND id < 400"),
        ("delete [400,500)", "DELETE FROM {t} WHERE id >= 400 AND id < 500"),
        ("update [500,600)", "UPDATE {t} SET v = 2 WHERE id >= 500 AND id < 600"),
    ]
    rounds = len(ops)
    barrier = ctx_barrier(3)
    ledgers = run_parallel(
        [
            (duck_mutator, (cfg, "e3", ops, barrier)),
            (duck_inserter, (cfg, "e3", 1, rounds, 5, barrier, "id, writer, round", 2.0)),
            (duck_inserter, (cfg, "e3", 2, rounds, 5, barrier, "id, writer, round", 2.0)),
        ]
    )
    conflicts, unsupported = tally(ledgers, "E3", notes)
    if unsupported:
        raise Unsupported(next(e["message"] for l in ledgers for e in l if e["kind"] == "unsupported"))

    expected = {i: 0 for i in range(800)}
    for entry, (label, _) in zip(ledgers[0], ops):
        if not entry["ok"]:
            continue
        lo, hi = (int(x) for x in label.split("[")[1].rstrip(")").split(","))
        for i in range(lo, hi):
            if label.startswith("delete"):
                expected.pop(i, None)
            else:
                expected[i] = 1 if lo == 200 else 2
    for ledger in ledgers[1:]:
        for entry in ledger:
            for i in entry["ids"]:
                expected[i] = None

    con = duck(cfg)
    rows = con.execute(f"SELECT id, v FROM {table_ref('e3')}").fetchall()
    con.close()
    actual = {}
    for i, v in rows:
        check(i not in actual, f"e3: row {i} appears twice")
        actual[i] = v
    check(set(actual) == set(expected), f"e3: rows differ: missing {sorted(set(expected) - set(actual))[:5]}, extra {sorted(set(actual) - set(expected))[:5]}")
    wrong = [i for i, v in expected.items() if v is not None and actual[i] != v]
    if wrong:
        raise StepFailed(f"e3: {len(wrong)} rows hold the wrong value, e.g. row {wrong[0]}: {actual[wrong[0]]} want {expected[wrong[0]]}")
    check_lineage(cfg, "e3", len(actual))
    applied = [label for entry, (label, _) in zip(ledgers[0], ops) if entry["ok"]]
    return f"applied {applied}, {conflicts} conflicts; {len(actual)} rows exactly as the ledgers say"


def e4_schema_change(cfg, notes):
    rounds = cfg["rounds"]
    create_duck_table(cfg, "e4")
    plan = [None] * rounds
    plan[1], plan[3] = "extra", "note"
    barrier = ctx_barrier(3)
    ledgers = run_parallel(
        [
            (duck_inserter, (cfg, "e4", 1, rounds, 5, barrier)),
            (duck_inserter, (cfg, "e4", 2, rounds, 5, barrier)),
            (schema_evolver, (cfg, "e4", plan, barrier)),
        ]
    )
    tally(ledgers[:2], "E4", notes)
    tally(ledgers[2:], "E4 schema change", {"surfaced_conflicts": 0})
    committed = sorted(i for l in ledgers[:2] for e in l for i in e["ids"])
    actual = sorted(ids_in(cfg, "e4"))
    check(actual == committed, f"e4: {len(actual)} rows, want the {len(committed)} committed")
    added = [e["column"] for e in ledgers[2] if e["column"] and e["ok"]]
    con = duck(cfg)
    columns = [r[0] for r in con.execute(f"DESCRIBE {table_ref('e4')}").fetchall()]
    nulls = con.execute(f"SELECT count(*) FROM {table_ref('e4')} WHERE {added[0]} IS NULL").fetchone()[0] if added else len(actual)
    con.close()
    for column in added:
        check(column in columns, f"e4: column {column} was added but DuckDB does not see it: {columns}")
    check(nulls == len(actual), f"e4: {len(actual) - nulls} rows have a value in a column nobody wrote")
    check_lineage(cfg, "e4", len(actual))
    return f"columns {added} added mid-race; {len(actual)} rows, all committed ones, readable by both engines"


def e5_readers(cfg, notes):
    rounds, rows = cfg["rounds"] * 2, 5
    create_duck_table(cfg, "e5")
    ctx = mp.get_context("spawn")
    stop = ctx.Event()
    queues = [ctx.Queue(), ctx.Queue()]
    readers = [ctx.Process(target=_reader_child, args=(cfg, "e5", stop, rows, q)) for q in queues]
    for p in readers:
        p.start()
    barrier = ctx_barrier(2)
    try:
        ledgers = run_parallel([(duck_inserter, (cfg, "e5", w + 1, rounds, rows, barrier)) for w in range(2)])
    finally:
        stop.set()
    observations = [q.get(timeout=JOIN_TIMEOUT) for q in queues]
    for p in readers:
        p.join(10)
    tally(ledgers, "E5", notes)
    final = len(ids_in(cfg, "e5"))
    distinct = 0
    for n, obs in enumerate(observations):
        if obs["errors"]:
            raise StepFailed(f"e5: reader {n} failed while writers committed: {obs['errors'][0]}")
        seen = obs["seen"]
        check(seen == sorted(seen), f"e5: reader {n} saw the row count go backwards: {seen}")
        torn = [c for c in seen if c % rows]
        if torn:
            raise StepFailed(f"e5: reader {n} saw {torn[0]} rows, which no commit of {rows} rows leaves")
        check(all(c <= final for c in seen), f"e5: reader {n} saw more rows than were ever committed")
        distinct += len(seen)
    return f"2 readers saw {distinct} distinct counts while {sum(e['ok'] for l in ledgers for e in l)} inserts committed; never torn, never backwards"


def _reader_child(cfg, name, stop, step, queue):
    try:
        queue.put(duck_reader(cfg, name, stop, step))
    except Exception:  # noqa: BLE001
        queue.put({"seen": [], "errors": [traceback.format_exc()[-500:]], "step": step})


def e6_transaction(cfg, notes):
    rounds = cfg["rounds"]
    create_duck_table(cfg, "e6a", "id BIGINT")
    create_duck_table(cfg, "e6b", "id BIGINT")
    barrier = ctx_barrier(2)
    ledgers = run_parallel(
        [
            (duck_transaction, (cfg, "e6a", "e6b", rounds, barrier)),
            (duck_inserter, (cfg, "e6b", 7, rounds, 1, barrier, "id")),
        ]
    )
    conflicts, unsupported = tally(ledgers, "E6", notes)
    if unsupported:
        raise Unsupported(next(e["message"] for l in ledgers for e in l if e["kind"] == "unsupported"))
    tx_ids = sorted(i for e in ledgers[0] for i in e["ids"])
    first = sorted(ids_in(cfg, "e6a"))
    second = sorted(i for i in ids_in(cfg, "e6b") if i < 1_000_000)
    other = sorted(i for i in ids_in(cfg, "e6b") if i >= 1_000_000)
    check(first == second, f"e6: a transaction landed in one table only: e6a has {first}, e6b has {second}")
    check(first == tx_ids, f"e6: the tables hold {first}, the transactions that committed wrote {tx_ids}")
    check(other == sorted(i for e in ledgers[1] for i in e["ids"]), "e6: the other writer's rows do not match its ledger")
    return f"{len(tx_ids)} of {rounds} two-table transactions committed, each in both tables; {conflicts} conflicts"


def e7_create_race(cfg, notes):
    names = [f"e7_{r}" for r in range(3)]
    barrier = ctx_barrier(2)
    ledgers = run_parallel([(duck_creator, (cfg, names, False, barrier)) for _ in range(2)])
    for n, name in enumerate(names):
        outcomes = [l[n] for l in ledgers]
        winners = [o for o in outcomes if o["ok"]]
        check(len(winners) == 1, f"{name}: {len(winners)} creators succeeded, want exactly one: {outcomes}")
        loser = next(o for o in outcomes if not o["ok"])
        check(
            "already exists" in loser["message"].lower() or loser["kind"] == "conflict",
            f"{name}: the losing create failed with {loser['message']}",
        )

    lenient = [f"e7b_{r}" for r in range(3)]
    barrier = ctx_barrier(2)
    ledgers = run_parallel([(duck_creator, (cfg, lenient, True, barrier)) for _ in range(2)])
    surfaced = 0
    for n, name in enumerate(lenient):
        outcomes = [l[n] for l in ledgers]
        check(any(o["ok"] for o in outcomes), f"{name}: no CREATE TABLE IF NOT EXISTS succeeded: {outcomes}")
        for o in outcomes:
            if o["ok"]:
                continue
            # Both creators checked, saw no table and asked to create it; the
            # catalog refused the second. Reporting that despite IF NOT EXISTS
            # is DuckDB's choice, so it is noted rather than failed.
            check(
                "already exists" in o["message"].lower() or o["kind"] == "conflict",
                f"{name}: CREATE TABLE IF NOT EXISTS failed with {o['message']}",
            )
            surfaced += 1
    notes["if_not_exists_races_surfaced"] = notes.get("if_not_exists_races_surfaced", 0) + surfaced

    listed = [ident[-1] for ident in iceberg(cfg).list_tables(NAMESPACE)]
    for name in names + lenient:
        check(listed.count(name) == 1, f"{name} is listed {listed.count(name)} times")
    con = duck(cfg)
    for name in names + lenient:
        con.execute(f"INSERT INTO {table_ref(name)} VALUES (1)")
        check(con.execute(f"SELECT count(*) FROM {table_ref(name)}").fetchone()[0] == 1, f"{name} is not writable")
    con.close()
    lenient_detail = "both IF NOT EXISTS succeed" if not surfaced else f"IF NOT EXISTS lost {surfaced} race(s) with a conflict (DuckDB's behavior)"
    return f"one winner per plain CREATE, {lenient_detail}; every table listed once and writable"


SCENARIOS = [
    ("E1 DuckDB writers race", e1_duckdb_writers),
    ("E2 DuckDB and pyiceberg race", e2_mixed_engines),
    ("E3 DELETE/UPDATE against INSERT", e3_mutations),
    ("E4 schema change mid-race", e4_schema_change),
    ("E5 readers during commits", e5_readers),
    ("E6 two-table transaction", e6_transaction),
    ("E7 CREATE TABLE race", e7_create_race),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog-url", required=True)
    parser.add_argument("--s3-endpoint", required=True, help="host:port of the S3 gateway")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--access-key", required=True)
    parser.add_argument("--secret-key", required=True)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--only", default="", help="comma-separated scenarios, e.g. E1,E6")
    args = parser.parse_args()

    cfg = {
        "catalog_url": args.catalog_url,
        "s3_host": args.s3_endpoint,
        "s3_url": f"http://{args.s3_endpoint}",
        "bucket": args.bucket,
        "access_key": args.access_key,
        "secret_key": args.secret_key,
        "writers": args.writers,
        "rounds": args.rounds,
    }
    print(f"duckdb {duckdb.__version__}, catalog {args.catalog_url}, bucket {args.bucket}")

    try:
        duckdb.connect().execute("LOAD iceberg; LOAD httpfs")
    except Exception as err:  # noqa: BLE001
        print(f"SKIP: the iceberg extension does not load: {str(err).splitlines()[0]}")
        return 0

    con = duck(cfg)
    con.execute(f"CREATE SCHEMA IF NOT EXISTS cat.{NAMESPACE}")
    con.close()

    notes = {"surfaced_conflicts": 0, "unsupported": []}
    only = {s.strip().upper() for s in args.only.split(",") if s.strip()}
    for name, scenario in SCENARIOS:
        if only and name.split()[0] not in only:
            continue
        started = time.time()
        try:
            detail = scenario(cfg, notes)
        except Unsupported as err:
            notes["unsupported"].append(name.split()[0])
            print(f"{name}: UNSUPPORTED by DuckDB, nothing reached the catalog: {err}")
            continue
        except StepFailed as err:
            print(f"FAIL: {name}: {err}")
            return 1
        except Exception as err:  # noqa: BLE001
            traceback.print_exc()
            print(f"FAIL: {name}: {type(err).__name__}: {str(err).splitlines()[0] if str(err) else ''}")
            return 1
        print(f"{name}: {detail} ({time.time() - started:.1f}s)")

    print("SUMMARY " + json.dumps(notes))
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
