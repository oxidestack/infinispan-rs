package vectors;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.*;
import java.util.*;

import org.infinispan.protostream.*;
import org.infinispan.protostream.config.Configuration;
import org.infinispan.protostream.impl.TagReaderImpl;
import org.infinispan.protostream.impl.TagWriterImpl;
import org.infinispan.protostream.impl.UnknownFieldSetImpl;
import org.infinispan.protostream.types.java.CommonContainerTypesSchema;
import org.infinispan.protostream.types.java.CommonTypesSchema;

/** Records the vectors of tests/vectors/protostream_*.tsv from the ProtoStream jars on the class path. */
public final class Record {

   static final HexFormat HEX = HexFormat.of();
   static final SerializationContext CTX = context(true);
   static final SerializationContext FLAT = context(false);
   static Path out;

   static SerializationContext context(boolean wrapElements) {
      SerializationContext ctx = ProtobufUtil.newSerializationContext(
            Configuration.builder().wrapCollectionElements(wrapElements).build());
      for (GeneratedSchema s : new GeneratedSchema[] {new CommonTypesSchema(), new CommonContainerTypesSchema(),
            new VectorSchemaImpl()}) {
         s.registerSchema(ctx);
         s.registerMarshallers(ctx);
      }
      return ctx;
   }

   interface Writes {
      void accept(TagWriter w) throws IOException;
   }

   static byte[] raw(Writes writes) throws IOException {
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      TagWriter w = TagWriterImpl.newInstance(CTX, baos);
      writes.accept(w);
      w.flush();
      return baos.toByteArray();
   }

   static byte[] bytes(String hex) {
      return HEX.parseHex(hex.replace(" ", ""));
   }

   static String hex(byte[] b) {
      return b.length == 0 ? "-" : HEX.formatHex(b);
   }

   static String error(Throwable e) {
      return "ERR:" + e.getClass().getSimpleName();
   }

   static PrintWriter open(String name) throws IOException {
      PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve(name), StandardCharsets.UTF_8));
      w.print("# Recorded by upstream-tools/protostream-vectors from ProtoStream 5.0.14.Final. Do not edit.\n");
      return w;
   }

   static void line(PrintWriter w, String... cols) {
      w.print(String.join("\t", cols) + "\n");
   }

   public static void main(String[] args) throws Exception {
      out = Path.of(args[0]);
      writer();
      reader();
      unknown();
      wrapped();
      types();
      messages();
      Upstream.record();
   }

   // ---- TagWriterImpl, one method call per line ----

   static void writer() throws IOException {
      try (PrintWriter w = open("protostream_writer.tsv")) {
         int[] numbers = {1, 15, 16, 2047, 2048, 536870911};
         for (int n : numbers) {
            line(w, "uint32", "" + n, "1", hex(raw(t -> t.writeUInt32(n, 1))));
         }
         for (int v : new int[] {0, 1, -1, 127, 128, 300, -300, Integer.MAX_VALUE, Integer.MIN_VALUE}) {
            line(w, "int32", "3", "" + v, hex(raw(t -> t.writeInt32(3, v))));
            line(w, "uint32", "3", "" + v, hex(raw(t -> t.writeUInt32(3, v))));
            line(w, "sint32", "3", "" + v, hex(raw(t -> t.writeSInt32(3, v))));
            line(w, "fixed32", "3", "" + v, hex(raw(t -> t.writeFixed32(3, v))));
            line(w, "sfixed32", "3", "" + v, hex(raw(t -> t.writeSFixed32(3, v))));
            line(w, "enum", "3", "" + v, hex(raw(t -> t.writeEnum(3, v))));
            line(w, "varint32", "0", "" + v, hex(raw(t -> t.writeVarint32(v))));
         }
         for (long v : new long[] {0, 1, -1, 128, -128, 1L << 35, Long.MAX_VALUE, Long.MIN_VALUE}) {
            line(w, "int64", "3", "" + v, hex(raw(t -> t.writeInt64(3, v))));
            line(w, "uint64", "3", "" + v, hex(raw(t -> t.writeUInt64(3, v))));
            line(w, "sint64", "3", "" + v, hex(raw(t -> t.writeSInt64(3, v))));
            line(w, "fixed64", "3", "" + v, hex(raw(t -> t.writeFixed64(3, v))));
            line(w, "sfixed64", "3", "" + v, hex(raw(t -> t.writeSFixed64(3, v))));
            line(w, "varint64", "0", "" + v, hex(raw(t -> t.writeVarint64(v))));
         }
         for (boolean v : new boolean[] {true, false}) {
            line(w, "bool", "3", "" + v, hex(raw(t -> t.writeBool(3, v))));
         }
         for (float v : new float[] {0f, -0f, 1.5f, Float.NaN, Float.NEGATIVE_INFINITY}) {
            line(w, "float", "3", "" + Float.floatToRawIntBits(v), hex(raw(t -> t.writeFloat(3, v))));
         }
         for (double v : new double[] {0d, -0d, 1.5, Double.NaN, Double.MIN_VALUE}) {
            line(w, "double", "3", "" + Double.doubleToRawLongBits(v), hex(raw(t -> t.writeDouble(3, v))));
         }
         for (String v : new String[] {"", "a", "h\u00e9\u20ac\uD83D\uDE00", "x".repeat(200)}) {
            line(w, "string", "3", hex(v.getBytes(StandardCharsets.UTF_8)), hex(raw(t -> t.writeString(3, v))));
         }
         for (byte[] v : new byte[][] {{}, {0, -1}, new byte[130]}) {
            line(w, "bytes", "3", hex(v), hex(raw(t -> t.writeBytes(3, v))));
         }
      }
   }

   // ---- TagReaderImpl ----

   static void reader() throws IOException {
      String[][] skips = {
            {"empty", ""}, {"varint", "0801"}, {"all_wire_types", "0801 11 0102030405060708 1a026162 2d01020304"},
            {"group", "0b 1001 0c 1801"}, {"nested_group", "0b 13 1801 14 0c"}, {"stray_end_group", "0c 0801"},
            {"wrong_end_group", "0b 14"}, {"unclosed_group", "0b 1001"}, {"field_zero", "0001"},
            {"wire_type_6", "0e"}, {"wire_type_7", "0f"}, {"tag_truncated", "80"},
            {"tag_over_32_bits", "8880808010 01"}, {"tag_top_bit", "f8ffffff0f 01"},
            {"tag_sign_extended", "f8ffffffffffffffff01 01"}, {"tag_ten_bytes_overflow", "88808080808080808002 01"},
            {"varint_eleven_bytes", "08 ffffffffffffffffffff01"}, {"varint_ten_bytes", "08 ffffffffffffffffff01"},
            {"varint_high_bits_dropped", "08 ffffffffffffffffff7f"}, {"varint_non_canonical", "08 8100"},
            {"varint_truncated", "08 ff"}, {"fixed32_truncated", "0d 010203"}, {"fixed64_truncated", "09 01020304050607"},
            {"length_truncated", "0a 05 6162"}, {"length_negative", "0a ffffffff0f"}, {"length_wraps_32_bits", "0a 8180808010 61"},
      };
      try (PrintWriter w = open("protostream_reader.tsv")) {
         for (String[] c : skips) {
            byte[] in = bytes(c[1]);
            String result;
            StringBuilder tags = new StringBuilder("ok:");
            try {
               TagReader r = TagReaderImpl.newInstance(CTX, in);
               int tag;
               while ((tag = r.readTag()) != 0) {
                  tags.append(tag).append(r.skipField(tag) ? "," : "!,");
               }
               result = tags.toString();
            } catch (Exception e) {
               result = error(e);
            }
            line(w, "skip", c[0], hex(in), result);
         }
         String[] strings = {"616263", "", "c080", "c1bf", "c2", "c241", "e0 8080", "e2 82", "e282 41", "eda080", "edbfbf",
               "eda080edb080", "efbfbf", "f0808080", "f09f98", "f09f9880", "f48fbfbf", "f4908080", "f5808080", "80", "bf41", "ff", "fe fe",
               "eda0", "eda041", "eda0c0", "ed8080", "f09f41", "f09041", "c341", "e241", "41e2"};
         int i = 0;
         for (String s : strings) {
            byte[] utf8 = bytes(s);
            byte[] in = raw(t -> t.writeBytes(1, utf8));
            TagReader r = TagReaderImpl.newInstance(CTX, in);
            r.readTag();
            line(w, "string", "s" + i++, hex(in), hex(r.readString().getBytes(StandardCharsets.UTF_8)));
         }
      }
   }

   // ---- UnknownFieldSetImpl ----

   static void unknown() throws IOException {
      String[][] cases = {
            {"empty", ""}, {"varint", "08ac02"}, {"negative_varint", "08 ffffffffffffffffff01"},
            {"non_canonical_varint", "08 8100"}, {"sorted_by_tag", "2801 1002 0803"},
            {"repeated_keeps_order", "0805 1001 0803"}, {"same_number_two_wire_types", "0a0161 0801"},
            {"fixed", "0d01020304 110102030405060708"}, {"bytes", "1a00 1a03616263"},
            {"group", "0b 1002 0801 0c"}, {"empty_group", "0b0c"}, {"nested_group", "13 0b 1801 0c 14"},
            {"stops_at_stray_end_group", "0801 0c 1002"}, {"unclosed_group", "0b 0801"}, {"truncated", "0a05"},
            {"tag_top_bit_rejected", "0801 8080808008 02"}, {"sign_extended_tag_sorts_first", "0801 f8ffffffffffffffff01 03"},
      };
      try (PrintWriter w = open("protostream_unknown.tsv")) {
         for (String[] c : cases) {
            byte[] in = bytes(c[1]);
            String result;
            try {
               UnknownFieldSetImpl set = new UnknownFieldSetImpl();
               set.readAllFields(TagReaderImpl.newInstance(CTX, in));
               result = hex(raw(set::writeTo));
            } catch (Exception e) {
               result = error(e);
            }
            line(w, c[0], hex(in), result);
         }
      }
   }

   // ---- WrappedMessage ----

   static String describe(SerializationContext ctx, Object o) throws IOException {
      if (o == null) return "null";
      if (o instanceof String s) return "String:" + hex(s.getBytes(StandardCharsets.UTF_8));
      if (o instanceof Character c) return "Character:" + (int) c;
      if (o instanceof Byte || o instanceof Short || o instanceof Integer || o instanceof Long)
         return o.getClass().getSimpleName() + ":" + o;
      if (o instanceof Float f) return "Float:" + Float.floatToRawIntBits(f);
      if (o instanceof Double d) return "Double:" + Double.doubleToRawLongBits(d);
      if (o instanceof Boolean b) return "Boolean:" + b;
      if (o instanceof byte[] b) return "byte[]:" + hex(b);
      if (o instanceof Date d) return "Date:" + d.getTime();
      if (o instanceof Instant i) return "Instant:" + i.getEpochSecond() + ":" + i.getNano();
      if (o instanceof Enum<?> e && !(o instanceof Month)) return "Enum:" + e.getDeclaringClass().getSimpleName() + ":" + e.ordinal();
      if (o instanceof Month m) return "Enum:Month:" + m.ordinal();
      List<Object> elements = null;
      if (o instanceof Collection<?> c) elements = new ArrayList<>(c);
      else if (o.getClass().isArray()) {
         elements = new ArrayList<>();
         for (int i = 0; i < java.lang.reflect.Array.getLength(o); i++) elements.add(java.lang.reflect.Array.get(o, i));
      }
      if (elements != null) {
         StringJoiner j = new StringJoiner(",", o.getClass().getSimpleName() + "[", "]");
         for (Object e : elements) j.add(describe(ctx, e));
         return j.toString();
      }
      String name = o instanceof ZoneOffset ? "ZoneOffset" : o instanceof ZoneId ? "ZoneId" : o.getClass().getSimpleName();
      return "Msg:" + name + ":" + hex(ProtobufUtil.toByteArray(ctx, o));
   }

   static void decode(PrintWriter w, String name, SerializationContext ctx, byte[] in) {
      String description;
      String again = "-";
      try {
         Object o = ProtobufUtil.fromWrappedByteArray(ctx, in);
         description = describe(ctx, o);
         again = hex(ProtobufUtil.toWrappedByteArray(ctx, o));
      } catch (Exception e) {
         description = error(e);
      }
      line(w, ctx == FLAT ? "flat" : "wrapped", name, hex(in), description, again);
   }

   static void value(PrintWriter w, String name, Object o) throws IOException {
      decode(w, name, CTX, ProtobufUtil.toWrappedByteArray(CTX, o));
   }

   static <C extends Collection<Object>> C fill(C c, Object... elements) {
      c.addAll(Arrays.asList(elements));
      return c;
   }

   static void crafted(PrintWriter w, String name, Writes writes) throws IOException {
      decode(w, name, CTX, raw(writes));
   }

   static void wrapped() throws IOException {
      try (PrintWriter w = open("protostream_wrapped.tsv")) {
         value(w, "null", null);
         int i = 0;
         for (Object o : new Object[] {
               "", "xyz", "h\u00e9\u20ac\uD83D\uDE00", "y".repeat(200),
               'c', '\0', '\uffff', (byte) 3, (byte) -128, (short) 3, (short) -32768,
               0, 3, -1, 300, Integer.MIN_VALUE, Integer.MAX_VALUE, 0L, 3L, -1L, Long.MIN_VALUE, Long.MAX_VALUE,
               0f, -0f, 3.14f, Float.NaN, 0d, 3.14d, Double.NaN, true, false,
               new byte[0], new byte[] {1, 2, 3, 4}, new byte[300],
               new Date(0), new Date(-1), new Date(1_700_000_000_123L),
               Instant.EPOCH, Instant.ofEpochSecond(-1, 999_999_999), Instant.ofEpochSecond(1_700_000_000L, 5),
         }) {
            value(w, "scalar_" + i++, o);
         }
         value(w, "enum_type_id", Color.GREEN);
         value(w, "enum_type_id_zero", Color.RED);
         value(w, "enum_type_name", Shape.CIRCLE);
         value(w, "enum_month", Month.OCTOBER);
         value(w, "message_type_name", new Named("n"));
         value(w, "message_empty", new Named(null));
         value(w, "message_type_id", Sample.full());
         value(w, "message_uuid", new UUID(-5, 7));
         value(w, "message_big_integer", BigInteger.valueOf(-129));
         value(w, "message_big_decimal", new BigDecimal("-1234567890123456789012.345"));
         value(w, "message_bitset", BitSet.valueOf(new long[] {0x8000000000000001L, 4}));
         value(w, "message_local_date", LocalDate.of(1985, 10, 26));
         value(w, "message_zone_offset", ZoneOffset.of("+07:00"));
         value(w, "message_zone_id", ZoneId.of("Europe/Paris"));
         value(w, "array_list_empty", new ArrayList<>());
         value(w, "array_list", fill(new ArrayList<>(), "a", 1, 2L, true, null, 'q', (byte) 1, (short) 2, 1.5f, 2.5d, new byte[] {9}, new Date(5)));
         value(w, "array_list_objects", fill(new ArrayList<>(), new Named("x"), null, Color.GREEN, Instant.ofEpochSecond(2, 3), new UUID(1, 2), "z"));
         value(w, "array_list_nested", fill(new ArrayList<>(), fill(new ArrayList<>(), "in"), new ArrayList<>(), new int[] {1}));
         value(w, "linked_list", fill(new LinkedList<>(), "a", "b"));
         value(w, "hash_set", fill(new HashSet<>(), "a", "b", "c"));
         value(w, "linked_hash_set", fill(new LinkedHashSet<>(), "c", "a"));
         value(w, "tree_set", fill(new TreeSet<>(), "b", "a"));
         value(w, "boolean_array", new boolean[] {true, false});
         value(w, "short_array", new short[] {1, -1});
         value(w, "int_array", new int[] {4, 7, 8});
         value(w, "int_array_empty", new int[0]);
         value(w, "long_array", new long[] {Long.MIN_VALUE});
         value(w, "float_array", new float[] {1f});
         value(w, "double_array", new double[] {1d});
         value(w, "boxed_boolean_array", new Boolean[] {true, null});
         value(w, "boxed_byte_array", new Byte[] {1, null});
         value(w, "boxed_short_array", new Short[] {1});
         value(w, "boxed_int_array", new Integer[] {1, null, 3});
         value(w, "boxed_long_array", new Long[] {1L});
         value(w, "boxed_float_array", new Float[] {1f});
         value(w, "boxed_double_array", new Double[] {1d});
         value(w, "string_array", new String[] {"a", null, ""});
         value(w, "object_array", new Object[] {"a", 1, null, new Named("o")});

         decode(w, "strings", FLAT, ProtobufUtil.toWrappedByteArray(FLAT, fill(new ArrayList<>(), "a1", "a2")));
         decode(w, "mixed_nulls", FLAT, ProtobufUtil.toWrappedByteArray(FLAT, fill(new ArrayList<>(), 1, null, "b")));
         decode(w, "message_last", FLAT, ProtobufUtil.toWrappedByteArray(FLAT, fill(new ArrayList<>(), "a", new Named("m"))));
         decode(w, "int_array", FLAT, ProtobufUtil.toWrappedByteArray(FLAT, new int[] {1, 2}));

         // Scalar kinds no Java value writes: decoded to Integer or Long.
         for (int v : new int[] {0, -1, Integer.MIN_VALUE, 77}) {
            crafted(w, "uint32_" + v, t -> t.writeUInt32(11, v));
            crafted(w, "fixed32_" + v, t -> t.writeFixed32(7, v));
            crafted(w, "sfixed32_" + v, t -> t.writeSFixed32(12, v));
            crafted(w, "sint32_" + v, t -> t.writeSInt32(14, v));
         }
         for (long v : new long[] {0, -1, Long.MIN_VALUE, 77}) {
            crafted(w, "uint64_" + v, t -> t.writeUInt64(4, v));
            crafted(w, "fixed64_" + v, t -> t.writeFixed64(6, v));
            crafted(w, "sfixed64_" + v, t -> t.writeSFixed64(13, v));
            crafted(w, "sint64_" + v, t -> t.writeSInt64(15, v));
         }
         crafted(w, "empty_input", t -> {});
         crafted(w, "char_truncates", t -> t.writeInt32(20, 0x12345));
         crafted(w, "short_truncates", t -> t.writeInt32(21, 0x18000));
         crafted(w, "byte_truncates", t -> t.writeInt32(22, 0x1ff));
         crafted(w, "trailing_after_scalar", t -> { t.writeInt32(5, 1); t.writeInt32(5, 2); });
         crafted(w, "null_at_top", t -> t.writeBool(26, true));
         crafted(w, "unknown_field", t -> t.writeInt32(31, 1));
         crafted(w, "scalar_wrong_wire_type", t -> t.writeInt32(9, 1));
         crafted(w, "type_id_alone", t -> t.writeUInt32(19, 70002));
         crafted(w, "message_alone", t -> t.writeBytes(17, new byte[0]));
         crafted(w, "enum_alone", t -> t.writeEnum(18, 1));
         crafted(w, "name_and_id", t -> { t.writeString(16, "vectors.Named"); t.writeUInt32(19, 70002); });
         crafted(w, "message_before_type", t -> { t.writeBytes(17, new byte[0]); t.writeString(16, "vectors.Named"); });
         crafted(w, "enum_unknown_value", t -> { t.writeUInt32(19, 70001); t.writeEnum(18, 9); });
         crafted(w, "extra_field_after_message", t -> { t.writeUInt32(19, 70002); t.writeBytes(17, new byte[0]); t.writeInt32(5, 1); });
         crafted(w, "instant_seconds_alone", t -> t.writeInt64(24, 1));
         crafted(w, "instant_nanos_first", t -> { t.writeInt32(25, 7); t.writeInt64(24, 9); });
         crafted(w, "instant_nanos_carry", t -> { t.writeInt64(24, 9); t.writeInt32(25, -1); });
         crafted(w, "instant_out_of_range", t -> { t.writeInt64(24, Long.MAX_VALUE); t.writeInt32(25, 0); });
         crafted(w, "enum_month_unknown", t -> { t.writeString(16, "org.infinispan.protostream.commons.Month"); t.writeEnum(18, 12); });
         String list = "org.infinispan.protostream.commons.ArrayList";
         crafted(w, "container_no_message", t -> { t.writeString(28, list); t.writeUInt32(27, 0); });
         crafted(w, "container_negative_size", t -> { t.writeString(28, list); t.writeUInt32(27, -1); t.writeBytes(30, new byte[0]); });
         crafted(w, "container_reordered", t -> { t.writeBytes(30, new byte[0]); t.writeUInt32(27, 1); t.writeString(28, list); t.writeInt32(5, 8); });
         crafted(w, "container_elements_missing", t -> { t.writeString(28, list); t.writeUInt32(27, 3); t.writeBytes(30, new byte[0]); t.writeInt32(5, 8); });
         crafted(w, "container_extra_element", t -> { t.writeString(28, list); t.writeUInt32(27, 0); t.writeBytes(30, new byte[0]); t.writeInt32(5, 8); });
         crafted(w, "container_element_not_a_value", t -> { t.writeString(28, list); t.writeUInt32(27, 1); t.writeBytes(30, new byte[0]); t.writeUInt32(19, 1); });
      }
   }

   // ---- the common types as bare messages ----

   static void type(PrintWriter w, Class<?> c, String name, byte[] in) {
      String again;
      try {
         Object o = ProtobufUtil.fromByteArray(CTX, in, c);
         again = o == null ? "null" : hex(ProtobufUtil.toByteArray(CTX, o));
      } catch (Exception e) {
         again = error(e);
      }
      line(w, c.getSimpleName(), name, hex(in), again);
   }

   static void values(PrintWriter w, Object... values) throws IOException {
      int i = 0;
      for (Object o : values) {
         Class<?> c = o instanceof ZoneOffset ? ZoneOffset.class : o instanceof ZoneId ? ZoneId.class : o.getClass();
         type(w, c, "value_" + i++, ProtobufUtil.toByteArray(CTX, o));
      }
   }

   static void types() throws IOException {
      try (PrintWriter w = open("protostream_types.tsv")) {
         values(w, new UUID(0, 0), new UUID(-1, 1), new UUID(0x0123456789abcdefL, 0xfedcba9876543210L));
         values(w, BigInteger.ZERO, BigInteger.ONE, BigInteger.valueOf(-1), BigInteger.valueOf(128), BigInteger.valueOf(-128), new BigInteger("123456789012345678901234567890"));
         values(w, BigDecimal.ZERO, new BigDecimal("1.50"), new BigDecimal("-1E+10"), new BigDecimal("0.000000001"));
         values(w, new BitSet(), BitSet.valueOf(new byte[] {1, 0, 2}));
         values(w, LocalDate.of(1985, 10, 26), LocalDate.ofEpochDay(0), LocalDate.ofEpochDay(-1), LocalDate.MIN, LocalDate.MAX);
         values(w, LocalTime.MIDNIGHT, LocalTime.MAX, LocalTime.of(23, 59, 59, 59));
         values(w, LocalDateTime.of(1985, 10, 26, 0, 59), LocalDateTime.of(1969, 12, 31, 23, 59, 59, 1));
         values(w, new Date(0), new Date(-1), new Date(1_700_000_000_123L));
         values(w, Instant.EPOCH, Instant.ofEpochSecond(-1, 1), Instant.ofEpochSecond(1_700_000_000L, 999_999_999));
         values(w, MonthDay.of(10, 26), MonthDay.of(2, 29));
         values(w, OffsetTime.of(23, 59, 59, 10, ZoneOffset.UTC), OffsetTime.of(1, 0, 0, 0, ZoneOffset.of("-05:30:15")));
         values(w, Period.of(10, 4, 3), Period.of(-1, 0, -3), Period.ZERO);
         values(w, Year.of(1985), Year.of(-1), Year.of(0));
         values(w, ZonedDateTime.of(1985, 10, 26, 0, 59, 0, 0, ZoneId.of("+07:00")), ZonedDateTime.of(2024, 3, 31, 3, 30, 0, 1, ZoneId.of("Europe/Paris")));
         values(w, ZoneId.of("Europe/Paris"), ZoneId.of("UTC"), ZoneId.of("UTC+7"), ZoneId.of("GMT-03:30"), ZoneId.of("UT"));
         values(w, ZoneOffset.UTC, ZoneOffset.of("+07:00"), ZoneOffset.of("-18:00"), ZoneOffset.of("+01:02:03"));

         type(w, UUID.class, "old_fields", raw(t -> { t.writeUInt64(1, 5); t.writeUInt64(2, -6); }));
         type(w, UUID.class, "old_fields_win", raw(t -> { t.writeUInt64(1, 5); t.writeUInt64(2, 6); t.writeFixed64(3, 7); t.writeFixed64(4, 8); }));
         type(w, UUID.class, "old_most_alone", raw(t -> t.writeUInt64(1, 5)));
         type(w, UUID.class, "empty", new byte[0]);
         type(w, UUID.class, "unknown_field_skipped", raw(t -> { t.writeFixed64(3, 7); t.writeFixed64(4, 8); t.writeInt32(9, 1); }));
         type(w, UUID.class, "reordered", raw(t -> { t.writeFixed64(4, 8); t.writeFixed64(3, 7); }));
         type(w, BigInteger.class, "redundant_zeros", raw(t -> t.writeBytes(1, bytes("0000007f"))));
         type(w, BigInteger.class, "redundant_ones", raw(t -> t.writeBytes(1, bytes("ffffff80"))));
         type(w, BigInteger.class, "no_bytes", raw(t -> t.writeBytes(1, new byte[0])));
         type(w, BigInteger.class, "missing", new byte[0]);
         type(w, BigDecimal.class, "scale_missing", raw(t -> t.writeBytes(1, bytes("05"))));
         type(w, BigDecimal.class, "unscaled_missing", raw(t -> t.writeInt32(2, 1)));
         type(w, BitSet.class, "trailing_zeros", raw(t -> t.writeBytes(1, bytes("01000000"))));
         type(w, BitSet.class, "missing", new byte[0]);
         type(w, LocalDate.class, "out_of_range", raw(t -> t.writeUInt64(1, Long.MAX_VALUE)));
         type(w, LocalDate.class, "missing", new byte[0]);
         type(w, LocalTime.class, "out_of_range", raw(t -> t.writeUInt64(1, 86_400_000_000_000L)));
         type(w, LocalDateTime.class, "time_missing", raw(t -> t.writeBytes(1, raw(u -> u.writeUInt64(1, 1)))));
         type(w, MonthDay.class, "bad_day", raw(t -> { t.writeInt32(1, 4); t.writeInt32(2, 31); }));
         type(w, MonthDay.class, "bad_month", raw(t -> { t.writeInt32(1, 13); t.writeInt32(2, 1); }));
         type(w, Year.class, "out_of_range", raw(t -> t.writeInt32(1, 1_000_000_000)));
         type(w, Period.class, "days_missing", raw(t -> { t.writeInt32(1, 1); t.writeInt32(2, 1); }));
         type(w, Instant.class, "nanos_carry", raw(t -> { t.writeInt64(24, 1); t.writeInt32(25, -1); }));
         for (String id : new String[] {"Z", "+7", "-07", "+0730", "+07:30", "+073015", "+07:30:15", "+00:00", "-00:00:00", "+18:00", "+18:01", "+19", "+07:60", "07:00", "+7:00", "", "z"}) {
            type(w, ZoneOffset.class, "id_" + (id.isEmpty() ? "empty" : id), raw(t -> t.writeString(1, id)));
         }
         for (String id : new String[] {"Z", "+7", "-07:30", "UTC", "GMT", "UT", "UTC0", "UTCZ", "GMT+1", "UT-0130", "UTC+19", "GMT0", "Asia/Tokyo", "Etc/GMT+3", "a", "-", "", "1ab", "Europe/Pa ris"}) {
            type(w, ZoneId.class, "id_" + (id.isEmpty() ? "empty" : id), raw(t -> t.writeString(1, id)));
         }
         type(w, ZonedDateTime.class, "zone_normalised", raw(t -> { t.writeUInt64(1, 1); t.writeUInt32(2, 2); t.writeString(3, "UTC+7"); }));
      }
   }

   // ---- a generated PROTO3, allowNullFields message with unknown fields ----

   static void message(PrintWriter w, Class<?> c, String name, byte[] in) {
      String again;
      try {
         again = hex(ProtobufUtil.toByteArray(CTX, ProtobufUtil.fromByteArray(CTX, in, c)));
      } catch (Exception e) {
         again = error(e);
      }
      line(w, c.getSimpleName(), name, hex(in), again);
   }

   static byte[] concat(byte[]... parts) {
      ByteArrayOutputStream o = new ByteArrayOutputStream();
      for (byte[] p : parts) o.writeBytes(p);
      return o.toByteArray();
   }

   static void messages() throws IOException {
      try (PrintWriter w = open("protostream_messages.tsv")) {
         byte[] full = ProtobufUtil.toByteArray(CTX, Sample.full());
         byte[] unknown = raw(t -> {
            t.writeString(100, "later");
            t.writeInt32(20, -2);
            t.writeFixed32(21, 3);
            t.writeFixed64(22, 4);
            t.writeTag(23, 3);
            t.writeInt32(1, 5);
            t.writeTag(23, 4);
         });
         message(w, Sample.class, "full", full);
         message(w, Sample.class, "zeroed", ProtobufUtil.toByteArray(CTX, Sample.zeroed()));
         message(w, Sample.class, "all_null", ProtobufUtil.toByteArray(CTX, new Sample()));
         message(w, Sample.class, "empty_input", new byte[0]);
         message(w, Sample.class, "unknown_fields", concat(unknown, full));
         message(w, Sample.class, "unknown_only", unknown);
         message(w, Sample.class, "known_number_other_wire_type", raw(t -> t.writeInt32(1, 5)));
         message(w, Sample.class, "duplicate_last_wins", raw(t -> { t.writeString(1, "a"); t.writeString(1, "b"); t.writeString(10, "x"); t.writeString(10, "y"); }));
         message(w, Sample.class, "unknown_enum_value", raw(t -> { t.writeEnum(9, 7); t.writeString(1, "e"); }));
         message(w, Sample.class, "map_value_missing", raw(t -> t.writeBytes(11, raw(u -> u.writeString(1, "k")))));
         message(w, Sample.class, "map_key_missing", raw(t -> t.writeBytes(11, raw(u -> u.writeBytes(2, raw(v -> { v.writeFixed64(3, 1); v.writeFixed64(4, 2); }))))));
         message(w, Sample.class, "map_duplicate_key", raw(t -> {
            for (int n = 1; n <= 2; n++) {
               int most = n;
               t.writeBytes(11, raw(u -> { u.writeString(1, "k"); u.writeBytes(2, raw(v -> { v.writeFixed64(3, most); v.writeFixed64(4, 0); })); }));
            }
         }));
         message(w, Sample.class, "bool_any_nonzero", raw(t -> t.writeUInt32(5, 2)));
         message(w, Sample.class, "end_group_stops", raw(t -> { t.writeString(1, "a"); t.writeTag(3, 4); t.writeString(10, "after"); }));
         message(w, Sample.class, "truncated", bytes("0a05"));
         message(w, Named.class, "label", ProtobufUtil.toByteArray(CTX, new Named("l")));
         message(w, Named.class, "unknown_skipped", concat(unknown, ProtobufUtil.toByteArray(CTX, new Named("l"))));
      }
   }
}
