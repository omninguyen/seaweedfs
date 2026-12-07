#!/usr/bin/env python3
"""Writes the Avro fixtures of the PutRows tests with the Apache Avro library.

    python3 -m venv venv && venv/bin/pip install avro==1.12.0 python-snappy
    venv/bin/python gen.py

Each NAME.avro file has a NAME.jsonl twin holding the same rows in the JSON
form of PutRows, which the tests read to compare both paths. blocks.avro has
no twin: its rows are id i and s "row-i" for i in 0..999.

java/GenFixtures.java writes the Java library's files, types-java.avro in
the writer schema of types.avro: run it after this script.
"""

import datetime
import decimal
import io
import json
import os
import uuid

import avro.datafile
import avro.io
import avro.schema

HERE = os.path.dirname(os.path.abspath(__file__))
UTC = datetime.timezone.utc


def nullable(t, null_first=True):
    return ["null", t] if null_first else [t, "null"]


TYPES_SCHEMA = {
    "type": "record",
    "name": "row",
    "namespace": "putrows.test",
    "fields": [
        {"name": "b", "type": nullable("boolean")},
        {"name": "i", "type": nullable("int", False)},
        {"name": "l", "type": nullable("int")},
        {"name": "l2", "type": nullable("long")},
        {"name": "f", "type": nullable("float")},
        {"name": "d", "type": nullable("float")},
        {"name": "d2", "type": nullable("double")},
        {"name": "dec", "type": nullable({"type": "bytes", "logicalType": "decimal", "precision": 7, "scale": 2})},
        {"name": "decf", "type": nullable({"type": "fixed", "name": "dec18", "size": 8, "logicalType": "decimal", "precision": 18, "scale": 3})},
        {"name": "dt", "type": nullable({"type": "int", "logicalType": "date"})},
        {"name": "tms", "type": nullable({"type": "int", "logicalType": "time-millis"})},
        {"name": "tus", "type": nullable({"type": "long", "logicalType": "time-micros"})},
        {"name": "tsz", "type": nullable({"type": "long", "logicalType": "timestamp-micros"})},
        {"name": "tszm", "type": nullable({"type": "long", "logicalType": "timestamp-millis"})},
        {"name": "ts", "type": nullable({"type": "long", "logicalType": "local-timestamp-micros"})},
        {"name": "ts2", "type": nullable({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": False})},
        {"name": "s", "type": nullable("string")},
        {"name": "e", "type": nullable({"type": "enum", "name": "color", "symbols": ["RED", "GREEN", "BLUE"]})},
        {"name": "u", "type": nullable({"type": "string", "logicalType": "uuid"})},
        {"name": "uf", "type": nullable({"type": "fixed", "name": "uuid16", "size": 16, "logicalType": "uuid"})},
        {"name": "bin", "type": nullable("bytes")},
        {"name": "fx", "type": nullable({"type": "fixed", "name": "four", "size": 4})},
        {"name": "st", "type": nullable({"type": "record", "name": "point", "fields": [
            {"name": "x", "type": "int"},
            {"name": "y", "type": nullable("string")},
        ]})},
        {"name": "li", "type": nullable({"type": "array", "items": nullable("string")})},
        {"name": "m", "type": nullable({"type": "map", "values": nullable("long")})},
        {"name": "mi", "type": nullable({"type": "array", "logicalType": "map", "items": {
            "type": "record", "name": "entry", "fields": [
                {"name": "key", "type": "int"},
                {"name": "value", "type": nullable("string")},
            ]}})},
        {"name": "req", "type": "long"},
    ],
}

U1 = "f79c3e09-677c-4bbd-a479-3f349cb785e7"
U2 = "00000000-0000-0000-0000-000000000001"

# (avro datum, JSON row) pairs
TYPES_ROWS = [
    (
        {
            "b": True, "i": 7, "l": -8, "l2": 9007199254740993, "f": 1.5, "d": 0.25, "d2": -2.5e300,
            "dec": decimal.Decimal("12345.67"), "decf": decimal.Decimal("-123456789012345.678"),
            "dt": datetime.date(2024, 2, 29), "tms": datetime.time(12, 34, 56, 789000),
            "tus": datetime.time(23, 59, 59, 999999),
            "tsz": datetime.datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
            "tszm": datetime.datetime(1969, 12, 31, 23, 59, 59, 999000, tzinfo=UTC),
            "ts": 1704164645123456,
            "ts2": datetime.datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
            "s": "naïve \"quoted\"", "e": "GREEN", "u": U1, "uf": uuid.UUID(U2).bytes,
            "bin": b"\x00\x01\xff", "fx": b"abcd",
            "st": {"x": 1, "y": "one"}, "li": ["a", None, "c"],
            "m": {"k1": 1, "k2": None}, "mi": [{"key": 3, "value": "three"}, {"key": -1, "value": None}],
            "req": 1,
        },
        {
            "b": True, "i": 7, "l": -8, "l2": 9007199254740993, "f": 1.5, "d": 0.25, "d2": -2.5e300,
            "dec": "12345.67", "decf": "-123456789012345.678",
            "dt": "2024-02-29", "tms": "12:34:56.789", "tus": "23:59:59.999999",
            "tsz": "2024-01-02T03:04:05.123456Z", "tszm": "1969-12-31T23:59:59.999Z",
            "ts": "2024-01-02T03:04:05.123456", "ts2": "2024-01-02T03:04:05.123456",
            "s": "naïve \"quoted\"", "e": "GREEN", "u": U1, "uf": U2,
            "bin": "AAH/", "fx": "YWJjZA==",
            "st": {"x": 1, "y": "one"}, "li": ["a", None, "c"],
            "m": {"k1": 1, "k2": None}, "mi": {"3": "three", "-1": None},
            "req": 1,
        },
    ),
    (
        {name: None for name in [f["name"] for f in TYPES_SCHEMA["fields"]] if name != "req"} | {"req": -2},
        {"req": -2},
    ),
    (
        {
            "b": False, "i": -2147483648, "l": 2147483647, "l2": -9223372036854775808, "f": -0.0, "d": float("inf"),
            "d2": float("-inf"), "dec": decimal.Decimal("-0.01"), "decf": decimal.Decimal("0"),
            "dt": datetime.date(1, 1, 1), "tms": datetime.time(0, 0), "tus": datetime.time(0, 0, 0, 1),
            "tsz": datetime.datetime(1, 1, 1, tzinfo=UTC), "tszm": datetime.datetime(9999, 12, 31, 23, 59, 59, 999000, tzinfo=UTC),
            "ts": -1, "ts2": datetime.datetime(1970, 1, 1, tzinfo=UTC),
            "s": "", "e": "BLUE", "u": U2.upper(), "uf": uuid.UUID(U1).bytes, "bin": b"", "fx": b"\x00\x00\x00\x00",
            "st": {"x": -1, "y": None}, "li": [], "m": {}, "mi": [], "req": 3,
        },
        {
            "b": False, "i": -2147483648, "l": 2147483647, "l2": "-9223372036854775808", "f": -0.0, "d": "Infinity",
            "d2": "-Infinity", "dec": "-0.01", "decf": "0",
            "dt": "0001-01-01", "tms": "00:00:00", "tus": "00:00:00.000001",
            "tsz": "0001-01-01T00:00:00Z", "tszm": "9999-12-31T23:59:59.999Z",
            "ts": "1969-12-31T23:59:59.999999", "ts2": "1970-01-01T00:00:00",
            "s": "", "e": "BLUE", "u": U2, "uf": U1, "bin": "", "fx": "AAAAAA==",
            "st": {"x": -1, "y": None}, "li": [], "m": {}, "mi": {}, "req": 3,
        },
    ),
]

# field-id and iceberg-field-name map fields to columns whose names Avro
# cannot spell, or that the writer renamed
IDS_SCHEMA = {
    "type": "record",
    "name": "row",
    "fields": [
        {"name": "renamed", "field-id": 1, "type": "long"},
        {"name": "my_x2Dcol", "iceberg-field-name": "my-col", "type": nullable("string")},
        {"name": "nested", "field-id": 3, "type": nullable({"type": "record", "name": "inner", "fields": [
            {"name": "a_renamed", "field-id": 4, "type": nullable("int")},
        ]})},
    ],
}

IDS_ROWS = [
    ({"renamed": 1, "my_x2Dcol": "x", "nested": {"a_renamed": 5}}, {"id": 1, "my-col": "x", "st": {"a": 5}}),
    ({"renamed": 2, "my_x2Dcol": None, "nested": None}, {"id": 2}),
]

BLOCKS_SCHEMA = {
    "type": "record",
    "name": "row",
    "fields": [{"name": "id", "type": "long"}, {"name": "s", "type": "string"}],
}


def write(name, schema, rows, codec="null", block_rows=0):
    parsed = avro.schema.parse(json.dumps(schema))
    buf = io.BytesIO()
    writer = avro.datafile.DataFileWriter(buf, avro.io.DatumWriter(), parsed, codec=codec)
    writer.sync_marker = b"putrows-fixture!"  # not random, for files that regenerate the same
    for i, row in enumerate(rows):
        writer.append(row)
        if block_rows and (i + 1) % block_rows == 0:
            writer.sync()
    writer.flush()
    with open(os.path.join(HERE, name), "wb") as f:
        f.write(buf.getvalue())


def write_jsonl(name, rows):
    with open(os.path.join(HERE, name), "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")


def main():
    for codec in ["null", "deflate", "snappy"]:
        suffix = "" if codec == "null" else "-" + codec
        write(f"types{suffix}.avro", TYPES_SCHEMA, [a for a, _ in TYPES_ROWS], codec)
    write_jsonl("types.jsonl", [j for _, j in TYPES_ROWS])
    write("ids.avro", IDS_SCHEMA, [a for a, _ in IDS_ROWS])
    write_jsonl("ids.jsonl", [j for _, j in IDS_ROWS])
    write("blocks.avro", BLOCKS_SCHEMA, [{"id": i, "s": f"row-{i}"} for i in range(1000)], "deflate", 100)


if __name__ == "__main__":
    main()
