// Writes the Java fixtures of the PutRows Avro tests with the Apache Avro
// Java library, the one Spark, Flink and Kafka clients write with:
//
//   - types-java.avro: the rows of types.jsonl, in the writer schema of
//     types.avro (which gen.py writes), codec snappy, a data block a row;
//   - keys-java.avro: maps keyed by a struct, a list and a map, written as
//     arrays of key-value records with "logicalType": "map", codec deflate.
//
// Run it from this directory with Java 21 and Maven:
//
//   mvn -q dependency:copy-dependencies -DoutputDirectory=lib
//   java -cp 'lib/*' GenFixtures.java
//
// The files land in the parent directory. Their sync markers are fixed, so
// a run writes the same bytes.

import java.io.File;
import java.io.FileOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;

public class GenFixtures {
  static final String U1 = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
  static final String U2 = "00000000-0000-0000-0000-000000000001";
  static final byte[] SYNC = "putrows-javafix!".getBytes(StandardCharsets.US_ASCII);

  static final String KEYS_SCHEMA = """
      {"type": "record", "name": "row", "namespace": "putrows.test", "fields": [
        {"name": "ms", "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "ms_entry", "fields": [
            {"name": "key", "type": {"type": "record", "name": "ms_key", "fields": [
              {"name": "a", "type": "int"},
              {"name": "b", "type": ["null", "string"]}]}},
            {"name": "value", "type": ["null", "long"]}]}}]},
        {"name": "ml", "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "ml_entry", "fields": [
            {"name": "key", "type": {"type": "array", "items": ["null", "double"]}},
            {"name": "value", "type": ["null", "string"]}]}}]},
        {"name": "mm", "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "mm_entry", "fields": [
            {"name": "key", "type": {"type": "map", "values": "int"}},
            {"name": "value", "type": ["null", "string"]}]}}]}]}
      """;

  public static void main(String[] args) throws Exception {
    File dir = new File("..");
    GenericData model = new GenericData();
    model.addLogicalTypeConversion(new Conversions.DecimalConversion());
    model.addLogicalTypeConversion(new Conversions.UUIDConversion());
    model.addLogicalTypeConversion(new TimeConversions.DateConversion());
    model.addLogicalTypeConversion(new TimeConversions.TimeMillisConversion());
    model.addLogicalTypeConversion(new TimeConversions.TimeMicrosConversion());
    model.addLogicalTypeConversion(new TimeConversions.TimestampMillisConversion());
    model.addLogicalTypeConversion(new TimeConversions.TimestampMicrosConversion());
    model.addLogicalTypeConversion(new TimeConversions.LocalTimestampMicrosConversion());

    Schema types;
    try (DataFileReader<GenericRecord> reader =
        new DataFileReader<>(new File(dir, "types.avro"), new GenericDatumReader<>())) {
      types = reader.getSchema();
    }
    try (DataFileWriter<GenericRecord> writer =
        new DataFileWriter<>(new GenericDatumWriter<GenericRecord>(types, model))) {
      writer.setCodec(CodecFactory.snappyCodec());
      writer.create(types, new FileOutputStream(new File(dir, "types-java.avro")), SYNC);
      for (GenericRecord row : typesRows(types)) {
        writer.append(row);
        writer.sync(); // a data block a row
      }
    }

    Schema keys = new Schema.Parser().parse(KEYS_SCHEMA);
    try (DataFileWriter<GenericRecord> writer =
        new DataFileWriter<>(new GenericDatumWriter<GenericRecord>(keys, model))) {
      writer.setCodec(CodecFactory.deflateCodec(6));
      writer.create(keys, new FileOutputStream(new File(dir, "keys-java.avro")), SYNC);
      for (GenericRecord row : keysRows(keys)) {
        writer.append(row);
      }
    }
  }

  // branch is the non-null branch of a field's union.
  static Schema branch(Schema record, String field) {
    for (Schema s : record.getField(field).schema().getTypes()) {
      if (s.getType() != Schema.Type.NULL) {
        return s;
      }
    }
    throw new IllegalArgumentException(field);
  }

  static byte[] uuidBytes(String s) {
    UUID u = UUID.fromString(s);
    return ByteBuffer.allocate(16).putLong(u.getMostSignificantBits()).putLong(u.getLeastSignificantBits()).array();
  }

  // typesRows are the rows of types.jsonl.
  static List<GenericRecord> typesRows(Schema s) {
    GenericRecord r1 = new GenericData.Record(s);
    r1.put("b", true);
    r1.put("i", 7);
    r1.put("l", -8);
    r1.put("l2", 9007199254740993L);
    r1.put("f", 1.5f);
    r1.put("d", 0.25f);
    r1.put("d2", -2.5e300);
    r1.put("dec", new BigDecimal("12345.67"));
    r1.put("decf", new BigDecimal("-123456789012345.678"));
    r1.put("dt", LocalDate.of(2024, 2, 29));
    r1.put("tms", LocalTime.of(12, 34, 56, 789_000_000));
    r1.put("tus", LocalTime.of(23, 59, 59, 999_999_000));
    r1.put("tsz", Instant.parse("2024-01-02T03:04:05.123456Z"));
    r1.put("tszm", Instant.parse("1969-12-31T23:59:59.999Z"));
    r1.put("ts", LocalDateTime.parse("2024-01-02T03:04:05.123456"));
    r1.put("ts2", Instant.parse("2024-01-02T03:04:05.123456Z")); // adjust-to-utc false: the wall clock
    r1.put("s", "naïve \"quoted\"");
    r1.put("e", new GenericData.EnumSymbol(branch(s, "e"), "GREEN"));
    r1.put("u", UUID.fromString(U1));
    r1.put("uf", new GenericData.Fixed(branch(s, "uf"), uuidBytes(U2)));
    r1.put("bin", ByteBuffer.wrap(new byte[] {0, 1, (byte) 0xff}));
    r1.put("fx", new GenericData.Fixed(branch(s, "fx"), "abcd".getBytes(StandardCharsets.US_ASCII)));
    GenericRecord point = new GenericData.Record(branch(s, "st"));
    point.put("x", 1);
    point.put("y", "one");
    r1.put("st", point);
    r1.put("li", new ArrayList<>(Arrays.asList("a", null, "c")));
    Map<String, Long> m = new LinkedHashMap<>();
    m.put("k1", 1L);
    m.put("k2", null);
    r1.put("m", m);
    Schema entry = branch(s, "mi").getElementType();
    GenericRecord e1 = new GenericData.Record(entry);
    e1.put("key", 3);
    e1.put("value", "three");
    GenericRecord e2 = new GenericData.Record(entry);
    e2.put("key", -1);
    e2.put("value", null);
    r1.put("mi", List.of(e1, e2));
    r1.put("req", 1L);

    GenericRecord r2 = new GenericData.Record(s);
    r2.put("req", -2L);

    GenericRecord r3 = new GenericData.Record(s);
    r3.put("b", false);
    r3.put("i", Integer.MIN_VALUE);
    r3.put("l", Integer.MAX_VALUE);
    r3.put("l2", Long.MIN_VALUE);
    r3.put("f", -0.0f);
    r3.put("d", Float.POSITIVE_INFINITY);
    r3.put("d2", Double.NEGATIVE_INFINITY);
    r3.put("dec", new BigDecimal("-0.01"));
    r3.put("decf", new BigDecimal("0.000"));
    r3.put("dt", LocalDate.of(1, 1, 1));
    r3.put("tms", LocalTime.MIDNIGHT);
    r3.put("tus", LocalTime.of(0, 0, 0, 1_000));
    r3.put("tsz", Instant.parse("0001-01-01T00:00:00Z"));
    r3.put("tszm", Instant.parse("9999-12-31T23:59:59.999Z"));
    r3.put("ts", LocalDateTime.parse("1969-12-31T23:59:59.999999"));
    r3.put("ts2", Instant.parse("1970-01-01T00:00:00Z"));
    r3.put("s", "");
    r3.put("e", new GenericData.EnumSymbol(branch(s, "e"), "BLUE"));
    r3.put("u", UUID.fromString(U2));
    r3.put("uf", new GenericData.Fixed(branch(s, "uf"), uuidBytes(U1)));
    r3.put("bin", ByteBuffer.wrap(new byte[0]));
    r3.put("fx", new GenericData.Fixed(branch(s, "fx"), new byte[4]));
    GenericRecord point3 = new GenericData.Record(branch(s, "st"));
    point3.put("x", -1);
    point3.put("y", null);
    r3.put("st", point3);
    r3.put("li", new ArrayList<String>());
    r3.put("m", new LinkedHashMap<String, Long>());
    r3.put("mi", new ArrayList<GenericRecord>());
    r3.put("req", 3L);
    return List.of(r1, r2, r3);
  }

  // keysRows are complexKeyRows of avro_mapkeys_test.go.
  static List<GenericRecord> keysRows(Schema s) {
    Schema msEntry = branch(s, "ms").getElementType();
    Schema msKey = msEntry.getField("key").schema();
    GenericRecord k1 = new GenericData.Record(msKey);
    k1.put("a", 1);
    k1.put("b", "x");
    GenericRecord k2 = new GenericData.Record(msKey);
    k2.put("a", 1);
    k2.put("b", null);
    GenericRecord ms1 = new GenericData.Record(msEntry);
    ms1.put("key", k1);
    ms1.put("value", 10L);
    GenericRecord ms2 = new GenericData.Record(msEntry);
    ms2.put("key", k2);
    ms2.put("value", null);

    Schema mlEntry = branch(s, "ml").getElementType();
    GenericRecord ml1 = new GenericData.Record(mlEntry);
    ml1.put("key", new ArrayList<>(Arrays.asList(1.5, null)));
    ml1.put("value", "a");
    GenericRecord ml2 = new GenericData.Record(mlEntry);
    ml2.put("key", new ArrayList<Double>());
    ml2.put("value", "empty");

    Schema mmEntry = branch(s, "mm").getElementType();
    Map<String, Integer> pq = new LinkedHashMap<>();
    pq.put("p", 1);
    pq.put("q", 2);
    GenericRecord mm1 = new GenericData.Record(mmEntry);
    mm1.put("key", pq);
    mm1.put("value", "pq");
    GenericRecord mm2 = new GenericData.Record(mmEntry);
    mm2.put("key", new LinkedHashMap<String, Integer>());
    mm2.put("value", null);

    GenericRecord r1 = new GenericData.Record(s);
    r1.put("ms", List.of(ms1, ms2));
    r1.put("ml", List.of(ml1, ml2));
    r1.put("mm", List.of(mm1, mm2));
    GenericRecord r2 = new GenericData.Record(s);
    return List.of(r1, r2);
  }
}
