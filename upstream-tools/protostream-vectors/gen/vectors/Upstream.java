package vectors;

import java.io.IOException;
import java.io.PrintWriter;
import java.util.*;

import org.infinispan.protostream.*;
import org.infinispan.protostream.domain.Account;
import org.infinispan.protostream.domain.Address;
import org.infinispan.protostream.domain.User;
import org.infinispan.protostream.domain.marshallers.*;
import org.infinispan.protostream.integrationtests.compliance.handwritten.CustomValue;
import org.infinispan.protostream.integrationtests.compliance.handwritten.CustomValueMarshaller;
import org.infinispan.protostream.integrationtests.compliance.handwritten.MapsTest;
import org.infinispan.protostream.integrationtests.compliance.handwritten.MapsTestMarshaller;
import org.infinispan.protostream.integrationtests.processor.marshaller.model.*;

/**
 * The bytes ProtoStream writes for the inputs of its own tests, through their own marshallers and generated schemas
 * (compiled from the pinned sources). The marshallers declared here repeat those of test classes that need JUnit.
 */
final class Upstream {

   static SerializationContext bank() throws IOException {
      SerializationContext ctx = ProtobufUtil.newSerializationContext();
      ctx.registerProtoFiles(FileDescriptorSource.fromResources(MarshallerRegistration.PROTOBUF_RES));
      ctx.registerMarshaller(new UserMarshaller());
      ctx.registerMarshaller(new GenderMarshaller());
      ctx.registerMarshaller(new AddressMarshaller());
      ctx.registerMarshaller(new AccountMarshaller());
      ctx.registerMarshaller(new LimitsMarshaller());
      ctx.registerMarshaller(new CurrencyMarshaller());
      return ctx;
   }

   static SerializationContext of(GeneratedSchema schema) {
      SerializationContext ctx = ProtobufUtil.newSerializationContext();
      schema.registerSchema(ctx);
      schema.registerMarshallers(ctx);
      return ctx;
   }

   static User user(Address... addresses) {
      User user = new User();
      user.setId(1);
      user.setName("John");
      user.setSurname("Batman");
      user.setGender(User.Gender.MALE);
      user.setAccountIds(new LinkedHashSet<>(Arrays.asList(1, 3)));
      user.setAddresses(Arrays.asList(addresses));
      return user;
   }

   static Account.Limits limits(double daily, double transaction, String... payees) {
      Account.Limits limits = new Account.Limits();
      limits.setMaxDailyLimit(daily);
      limits.setMaxTransactionLimit(transaction);
      limits.setPayees(payees);
      return limits;
   }

   static void record() throws IOException {
      try (PrintWriter w = Record.open("protostream_upstream.tsv")) {
         SerializationContext bank = bank();
         User one = user(new Address("Old Street", "XYZ42", -12));
         User two = user(new Address("Old Street", "XYZ42", -12), new Address("Bond Street", "W23", 2));
         both(w, "user_one_address", bank, one);
         both(w, "user_two_addresses", bank, two);

         Account account = new Account();
         account.setId(1);
         account.setDescription("test account");
         account.setCurrencies(new Account.Currency[] {Account.Currency.BRL});
         account.setCreationDate(new Date(1500508800000L));
         account.setHardLimits(limits(0.0, 0.0));
         account.setBlurb(Arrays.asList(new byte[0], new byte[] {1, 2, 3}));
         both(w, "account", bank, account);
         account.setLimits(limits(1.5, 3.5, "Madoff", "Ponzi"));
         account.setHardLimits(limits(5, 35));
         account.setBlurb(Arrays.asList(new byte[0], new byte[] {123}, new byte[] {1, 2, 3, 4}));
         account.setCurrencies(new Account.Currency[] {Account.Currency.USD, Account.Currency.BRL});
         both(w, "account_two_currencies", bank, account);

         arrays(w);
         generic(w);
         x(w);

         SerializationContext maps = ProtobufUtil.newSerializationContext();
         maps.registerProtoFiles(FileDescriptorSource.fromResources("/maps.proto"));
         maps.registerMarshaller(new CustomValueMarshaller());
         maps.registerMarshaller(new MapsTestMarshaller());
         MapsTest map = new MapsTest();
         map.stringmap = ordered("k1", "v1", "k2", "v2");
         map.custommap = ordered(1, new CustomValue(1, "s1"), 2, new CustomValue(2, "s2"));
         both(w, "maps_test", maps, map);

         generated(w);
      }
   }

   static <K, V> Map<K, V> ordered(K k1, V v1, K k2, V v2) {
      Map<K, V> map = new LinkedHashMap<>();
      map.put(k1, v1);
      map.put(k2, v2);
      return map;
   }

   static void both(PrintWriter w, String name, SerializationContext ctx, Object o) throws IOException {
      Record.line(w, name + ".body", Record.hex(ProtobufUtil.toByteArray(ctx, o)));
      wrapped(w, name, ctx, o);
   }

   static void wrapped(PrintWriter w, String name, SerializationContext ctx, Object o) throws IOException {
      Record.line(w, name + ".wrapped", Record.hex(ProtobufUtil.toWrappedByteArray(ctx, o)));
   }

   static void arrays(PrintWriter w) throws IOException {
      SerializationContext ints = ProtobufUtil.newSerializationContext();
      ints.registerProtoFiles(FileDescriptorSource.fromString("test_array_wrapper.proto",
            "syntax = \"proto3\";\npackage test_array_wrapper;\n/** @TypeId(75000) */\n"
                  + "message MyIntegerArray {\n   repeated int32 value = 1;\n}\n"));
      ints.registerMarshaller(new MessageMarshaller<int[]>() {
         public int[] readFrom(ProtoStreamReader reader) throws IOException {
            return reader.readInts("value");
         }

         public void writeTo(ProtoStreamWriter writer, int[] value) throws IOException {
            writer.writeInts("value", value);
         }

         public Class<int[]> getJavaClass() {
            return int[].class;
         }

         public String getTypeName() {
            return "test_array_wrapper.MyIntegerArray";
         }
      });
      wrapped(w, "int_array", ints, new int[] {3, 1, 4, 1, 5});

      SerializationContext messages = ProtobufUtil.newSerializationContext();
      messages.registerProtoFiles(FileDescriptorSource.fromString("test_array_wrapper.proto",
            "syntax = \"proto2\";\npackage test_array_wrapper;\n/** @TypeId(75000) */\n"
                  + "message MyMessageArray {\n   repeated MyMessage value = 1;\n}\n/** @TypeId(75001) */\n"
                  + "message MyMessage {\n   optional string field1 = 1;\n}\n"));
      messages.registerMarshaller(new MessageMarshaller<String[]>() {
         public String[] readFrom(ProtoStreamReader reader) throws IOException {
            return reader.readArray("value", String.class);
         }

         public void writeTo(ProtoStreamWriter writer, String[] value) throws IOException {
            MyMessage[] wrappedValues = Arrays.stream(value).map(MyMessage::new).toArray(MyMessage[]::new);
            writer.writeArray("value", wrappedValues, MyMessage.class);
         }

         public Class<String[]> getJavaClass() {
            return String[].class;
         }

         public String getTypeName() {
            return "test_array_wrapper.MyMessageArray";
         }
      });
      messages.registerMarshaller(new MessageMarshaller<MyMessage>() {
         public MyMessage readFrom(ProtoStreamReader reader) throws IOException {
            return new MyMessage(reader.readString("field1"));
         }

         public void writeTo(ProtoStreamWriter writer, MyMessage value) throws IOException {
            writer.writeString("field1", value.field1);
         }

         public Class<MyMessage> getJavaClass() {
            return MyMessage.class;
         }

         public String getTypeName() {
            return "test_array_wrapper.MyMessage";
         }
      });
      wrapped(w, "message_array", messages, new String[] {"1", "2", "3"});
   }

   record MyMessage(String field1) {
   }

   /** {@code GenericObjectTest}'s object: a type name and its int32 or string properties, in order. */
   record Generic(String typeName, Map<String, Object> props) {
   }

   static final class GenericMarshaller implements MessageMarshaller<Generic> {
      private final Generic shape;

      GenericMarshaller(Generic shape) {
         this.shape = shape;
      }

      public Generic readFrom(ProtoStreamReader reader) {
         throw new UnsupportedOperationException();
      }

      public void writeTo(ProtoStreamWriter writer, Generic value) throws IOException {
         writer.writeString("typeName", value.typeName());
         for (Map.Entry<String, Object> p : value.props().entrySet()) {
            if (p.getValue() instanceof Integer i) {
               writer.writeInt(p.getKey(), i);
            } else {
               writer.writeString(p.getKey(), p.getValue().toString());
            }
         }
      }

      public Class<Generic> getJavaClass() {
         return Generic.class;
      }

      public String getTypeName() {
         return shape.typeName();
      }
   }

   static void generic(PrintWriter w) throws IOException {
      Generic one = new Generic("type1", ordered("eyes", "blue", "age", 23));
      Generic two = new Generic("type2", ordered("country", "Jamaica", "currency", "jmd"));
      SerializationContext ctx = ProtobufUtil.newSerializationContext();
      ctx.registerProtoFiles(FileDescriptorSource.fromString("testFlatDynamicEntity.proto",
            "message type1 {\n string typeName = 1;\n string eyes=2;\n int32 age=3;\n}\n"
                  + "message type2 {\n string typeName = 1;\n string country=2;\n string currency=3;\n}\n"));
      ctx.registerMarshallerProvider(new SerializationContext.InstanceMarshallerProvider<Generic>() {
         public Set<String> getTypeNames() {
            return Set.of("type1", "type2");
         }

         public Class<Generic> getJavaClass() {
            return Generic.class;
         }

         public String getTypeName(Generic instance) {
            return instance.typeName();
         }

         public BaseMarshaller<Generic> getMarshaller(Generic instance) {
            return new GenericMarshaller(instance);
         }

         public BaseMarshaller<Generic> getMarshaller(String typeName) {
            return new GenericMarshaller(typeName.equals("type1") ? one : two);
         }
      });
      wrapped(w, "generic_type1", ctx, one);
      wrapped(w, "generic_type2", ctx, two);
   }

   /** The class {@code X} of {@code FullBufferReadTest} and {@code SerializationContextImplTest}. */
   record X(Integer f1, Long f2) {
   }

   static void x(PrintWriter w) throws IOException {
      wrapped(w, "x_one_field", x("syntax = \"proto3\";\npackage test;\nmessage X {\n optional int32 f = 1;\n}"),
            new X(1234, null));
      wrapped(w, "x_two_fields", x("package test;\nmessage X {\n optional int32 f1 = 1;\n optional int64 f2 = 2;\n}"),
            new X(1234, 4321L));
   }

   static SerializationContext x(String schema) throws IOException {
      SerializationContext ctx = ProtobufUtil.newSerializationContext();
      ctx.registerProtoFiles(FileDescriptorSource.fromString("file.proto", schema));
      ctx.registerMarshaller(new ProtobufTagMarshaller<X>() {
         public X read(ReadContext rc) {
            throw new UnsupportedOperationException();
         }

         public void write(WriteContext wc, X x) throws IOException {
            wc.getWriter().writeInt32(1, x.f1());
            if (x.f2() != null) {
               wc.getWriter().writeInt64(2, x.f2());
            }
         }

         public Class<X> getJavaClass() {
            return X.class;
         }

         public String getTypeName() {
            return "test.X";
         }
      });
      return ctx;
   }

   static void generated(PrintWriter w) throws IOException {
      UUID uuid = new UUID(0x0123456789abcdefL, 0xfedcba9876543210L);
      ModelWithMap maps = new ModelWithMap();
      maps.setAdapterMap(Map.of("a", uuid));
      maps.setSimpleMap(Map.of("b", 1));
      maps.setEnumMap(Map.of("c", SimpleEnum.FIRST));
      wrapped(w, "model_with_map", of(MapSchema.INSTANCE), maps);
      MapOfLong longs = new MapOfLong();
      longs.data = Map.of("1", 1L);
      wrapped(w, "map_of_long", of(MapSchema.INSTANCE), longs);

      SerializationContext football = of(FootballSchema.INSTANCE);
      wrapped(w, "proto2_null_player", football, new Player(null, null, null, 0, null));
      wrapped(w, "proto2_null_record", football, new SimpleRecord(null, null));
      SerializationContext allow = of(new AllowImpl());
      wrapped(w, "allow_nulls_model", allow, new NullTestModel());
      wrapped(w, "allow_nulls_record", allow, new SimpleRecord(null, null));
   }
}
