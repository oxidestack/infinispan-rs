package gen;

import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.*;

import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.Configuration;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.distribution.ch.impl.HashFunctionPartitioner;
import org.infinispan.distribution.group.Group;
import org.infinispan.distribution.group.Grouper;
import org.infinispan.distribution.group.impl.GroupManagerImpl;
import org.infinispan.distribution.group.impl.GroupingPartitioner;

/**
 * tests/vectors/dist_keys.hex: {@code kind TAB value TAB segments}, the segments for 1, 7, 60, 256 and 1000 segments.
 * Strings and group names are the hex of their UTF-8 form. Grouped keys go through GroupingPartitioner over
 * GroupManagerImpl with the two groupers below.
 */
public class DistKeyVectorGen {
   static final int[] SEGMENTS = {1, 7, 60, 256, 1000};

   /** A key with no group of its own. */
   record Plain(int hash) {
      @Override
      public int hashCode() {
         return hash;
      }
   }

   /** A key that names its group with {@code @Group}. */
   static final class Annotated {
      final String group;
      final int hash;

      Annotated(String group, int hash) {
         this.group = group;
         this.hash = hash;
      }

      @Group
      String group() {
         return group;
      }

      @Override
      public int hashCode() {
         return hash;
      }
   }

   /** Groups a String key "session/x" by its first part, and replaces the group of "drop:..." keys by none. */
   static final class PrefixGrouper implements Grouper<String> {
      @Override
      public Object computeGroup(String key, Object group) {
         int slash = key.indexOf('/');
         return slash < 0 ? group : key.substring(0, slash);
      }

      @Override
      public Class<String> getKeyType() {
         return String.class;
      }
   }

   static final class SuffixGrouper implements Grouper<Annotated> {
      @Override
      public Object computeGroup(Annotated key, Object group) {
         return key.hash < 0 ? null : key.hash % 2 == 0 ? group : group + "!";
      }

      @Override
      public Class<Annotated> getKeyType() {
         return Annotated.class;
      }
   }

   static String hex(byte[] b) {
      return HexFormat.of().formatHex(b);
   }

   static String segments(java.util.function.IntFunction<Integer> f) {
      StringJoiner j = new StringJoiner(",");
      for (int n : SEGMENTS) j.add(Integer.toString(f.apply(n)));
      return j.toString();
   }

   static void line(PrintWriter out, String kind, String value, Object key) {
      out.println(kind + "\t" + value + "\t" + segments(n -> HashFunctionPartitioner.instance(n).getSegment(key)));
   }

   public static void main(String[] args) throws Exception {
      Random r = new Random(15_0_19);
      ConfigurationBuilder b = new ConfigurationBuilder();
      b.clustering().cacheMode(CacheMode.DIST_SYNC).hash().groups().enabled()
            .addGrouper(new PrefixGrouper()).addGrouper(new SuffixGrouper());
      Configuration cfg = b.build();
      GroupManagerImpl groups = new GroupManagerImpl(cfg);
      try (PrintWriter out = new PrintWriter(args[0], "UTF-8")) {
         String[] alphabet = {"a", "Z", "0", "-", "\u007f", "\u0080", "é", "\u07ff", "\u0800", "€", "漢", "\uffff", "😀", "𐍈"};
         for (int len = 0; len <= 40; len++) {
            for (int variant = 0; variant < 3; variant++) {
               StringBuilder s = new StringBuilder();
               for (int i = 0; i < len; i++) {
                  s.append(alphabet[variant == 0 ? r.nextInt(4) : r.nextInt(alphabet.length)]);
               }
               String v = s.toString();
               line(out, "string", hex(v.getBytes(StandardCharsets.UTF_8)), v);
            }
         }
         for (int i = 0; i < 20; i++) {
            String v = new java.util.UUID(r.nextLong(), r.nextLong()).toString();
            line(out, "string", hex(v.getBytes(StandardCharsets.UTF_8)), v);
         }
         for (int len = 0; len <= 40; len++) {
            byte[] v = new byte[len];
            r.nextBytes(v);
            line(out, "bytes", hex(v), v);
         }
         // MurmurHash3 throws ArrayIndexOutOfBoundsException on an empty long[]
         for (int len = 1; len <= 5; len++) {
            long[] v = new long[len];
            StringJoiner j = new StringJoiner(",");
            for (int i = 0; i < len; i++) j.add(Long.toString(v[i] = r.nextLong()));
            line(out, "longs", j.toString(), v);
         }
         int[] ints = {0, 1, -1, 127, 128, 255, 256, Integer.MIN_VALUE, Integer.MAX_VALUE, 0x80808080};
         for (int i = 0; i < 40; i++) {
            int v = i < ints.length ? ints[i] : r.nextInt();
            line(out, "int", Integer.toString(v), Integer.valueOf(v));
            line(out, "hashcode", Integer.toString(v), new Plain(v));
         }
         for (int i = 0; i < 20; i++) {
            long v = i == 0 ? -1L : i == 1 ? Long.MIN_VALUE : r.nextLong();
            line(out, "long", Long.toString(v), Long.valueOf(v));
            java.util.UUID u = new java.util.UUID(r.nextLong(), v);
            line(out, "uuid", u.getMostSignificantBits() + "," + u.getLeastSignificantBits(), u);
         }
         line(out, "boolean", "true", Boolean.TRUE);
         line(out, "boolean", "false", Boolean.FALSE);
         for (int i = 0; i < 12; i++) {
            String key = i % 4 == 0 ? "plain" + i : "session" + (i % 3) + "/client" + i;
            out.println("grouped-string\t" + hex(key.getBytes(StandardCharsets.UTF_8)) + "\t"
                  + segments(n -> new GroupingPartitioner(HashFunctionPartitioner.instance(n), groups).getSegment(key)));
         }
         for (int i = -3; i < 9; i++) {
            String group = "g" + (i & 3);
            Annotated key = new Annotated(group, i * 7919);
            out.println("grouped-annotated\t" + hex(group.getBytes(StandardCharsets.UTF_8)) + "," + (i * 7919) + "\t"
                  + segments(n -> new GroupingPartitioner(HashFunctionPartitioner.instance(n), groups).getSegment(key)));
         }
      }
   }
}
