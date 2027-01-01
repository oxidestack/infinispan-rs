package gen;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;

import org.infinispan.container.entries.TransientCacheValue;
import org.infinispan.container.entries.TransientMortalCacheValue;
import org.infinispan.remoting.responses.SuccessfulResponse;

/**
 * tests/vectors/marshaller_values.hex: `label TAB hex`. `value:`, `array:` and `resp:` lines are what the real
 * GlobalMarshaller writes; `java:` lines are plain JDK serialization streams, as JavaSerializationMarshaller writes.
 */
public class MarshallerValueVectorGen {
   static String java(Object o) throws Exception {
      ByteArrayOutputStream b = new ByteArrayOutputStream();
      try (ObjectOutputStream s = new ObjectOutputStream(b)) {
         s.writeObject(o);
      }
      StringBuilder sb = new StringBuilder();
      for (byte x : b.toByteArray()) sb.append(String.format("%02x", x));
      return sb.toString();
   }

   public static void main(String[] args) throws Exception {
      try (Marshal m = new Marshal(); PrintWriter out = new PrintWriter(args[0], "UTF-8")) {
         out.println("value:string\t" + m.hex("23"));
         out.println("value:bytes\t" + m.hex(new byte[]{1, 2, 3}));
         out.println("array:object-empty\t" + m.hex(new Object[]{}));
         out.println("array:string-null-foo\t" + m.hex(new String[]{null, "foo"}));
         out.println("array:string-foo-bar\t" + m.hex(new String[]{"foo", "bar"}));
         out.println("array:object-doubles\t" + m.hex(new Object[]{1.2, 3.4}));
         out.println("array:string-nulls\t" + m.hex(new String[3]));
         out.println("array:string-a\t" + m.hex(new String[]{"a", "a", "a"}));
         out.println("resp:icv-transient\t" + m.hex(SuccessfulResponse.create(
               new TransientCacheValue("v", 20_000L, 1_700_000_000_456L))));
         out.println("resp:icv-transient-mortal\t" + m.hex(SuccessfulResponse.create(
               new TransientMortalCacheValue("v", 1_700_000_000_123L, 10_000L, 20_000L, 1_700_000_000_456L))));

         out.println("java:byte-array\t" + java(new byte[0]));
         out.println("java:short-array\t" + java(new short[0]));
         out.println("java:int-array\t" + java(new int[0]));
         out.println("java:long-array\t" + java(new long[0]));
         out.println("java:float-array\t" + java(new float[0]));
         out.println("java:double-array\t" + java(new double[0]));
         out.println("java:char-array\t" + java(new char[0]));
         out.println("java:boolean-array\t" + java(new boolean[0]));
         Object[] boxed = {Byte.MAX_VALUE, Short.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE, Float.MAX_VALUE,
               Double.MAX_VALUE, 'c', "String", BigDecimal.TEN, BigInteger.TEN, Instant.ofEpochSecond(1_700_000_000L, 123_000_000)};
         for (Object o : boxed) {
            Object array = java.lang.reflect.Array.newInstance(o.getClass(), 1);
            java.lang.reflect.Array.set(array, 0, o);
            out.println("java:" + o.getClass().getSimpleName() + "\t" + java(o));
            out.println("java:" + o.getClass().getSimpleName() + "-array\t" + java(array));
         }
      }
   }
}
