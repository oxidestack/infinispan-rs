package gen;

import java.io.PrintWriter;
import java.util.*;

import org.infinispan.distribution.ch.ConsistentHashFactory;
import org.infinispan.distribution.ch.impl.DefaultConsistentHash;
import org.infinispan.distribution.ch.impl.DefaultConsistentHashFactory;
import org.infinispan.distribution.ch.impl.SyncConsistentHashFactory;
import org.infinispan.distribution.ch.impl.TopologyAwareSyncConsistentHashFactory;
import org.infinispan.remoting.transport.Address;

/**
 * tests/vectors/dist_ch.hex: chains of member changes through the unmodified consistent hash factories.
 *
 * <pre>pool TAB name TAB member,member,...
 * chain TAB factory TAB pool TAB numOwners TAB numSegments TAB step|step|... TAB result|result|...</pre>
 * A step is {@code member indices;capacity factors}. The first result is {@code create}; each later result is three
 * hashes joined by {@code /}: {@code updateMembers} of the previous step's rebalanced hash, its {@code rebalance}, and
 * the {@code union} of the previous step's hash with the updated one.
 */
public class DistChVectorGen {
   static final Map<String, List<Address>> POOLS = new LinkedHashMap<>();

   static {
      List<Address> plain = new ArrayList<>(), persistent = new ArrayList<>(), sites = new ArrayList<>(),
            racks = new ArrayList<>(), machines = new ArrayList<>(), mixed = new ArrayList<>(),
            oneSite = new ArrayList<>(), big = new ArrayList<>();
      for (int i = 0; i < 9; i++) {
         plain.add(DistMembers.uuid(i));
         persistent.add(DistMembers.persistent(i));
         sites.add(DistMembers.located(i, "s" + (i % 2), null, "m" + i));
         racks.add(DistMembers.located(i, "s0", "r" + (i % 3), "m" + i));
         machines.add(DistMembers.located(i, null, null, "m" + (i % 4)));
         oneSite.add(DistMembers.located(i, "dc", "r", "m"));
         mixed.add(DistMembers.located(i, "s" + (i < 6 ? 0 : i < 8 ? 1 : 2), "r" + (i % 2), "m" + (i % 5)));
      }
      for (int i = 0; i < 24; i++) {
         big.add(DistMembers.located(100 + i, "s" + (i % 3), "r" + (i % 4), "m" + (i % 7)));
      }
      POOLS.put("plain", plain);
      POOLS.put("persistent", persistent);
      POOLS.put("sites", sites);
      POOLS.put("racks", racks);
      POOLS.put("machines", machines);
      POOLS.put("one", oneSite);
      POOLS.put("mixed", mixed);
      POOLS.put("big", big);
   }

   static final int[][] CHAIN = {
         {0, 1, 2}, {0, 1, 2, 3}, {0, 1, 2, 3, 4, 5, 6}, {1, 3, 4, 6}, {1, 3, 4, 6, 7, 8, 0}, {8}, {8, 2},
         {0, 1, 2, 3, 4, 5, 6, 7, 8}, {6, 7, 8}};

   static float[] factors(int variant, int[] step) {
      if (variant == 0) return null;
      if (variant >= 5) return overflowing(variant, step);
      float[] cf = new float[step.length];
      for (int i = 0; i < step.length; i++) {
         int m = step[i];
         cf[i] = variant == 1 ? 1f : variant == 2 ? (m % 3 == 0 ? 2f : m % 3 == 1 ? 1f : 0.5f)
               : variant == 3 ? (m % 4 == 3 && step.length > 1 ? 0f : 1f) : (m == 2 || m == 7 ? 100f : 1f);
      }
      return cf;
   }

   /** Factors whose sum is not finite: some infinite, all infinite, or each finite. */
   static float[] overflowing(int variant, int[] step) {
      float[] cf = new float[step.length];
      for (int i = 0; i < step.length; i++) {
         boolean huge = variant == 6 || i % 2 == 0;
         cf[i] = huge ? (variant == 7 ? Float.MAX_VALUE : Float.POSITIVE_INFINITY) : 1f;
      }
      return cf;
   }

   static void chain(PrintWriter out, String kind, ConsistentHashFactory<DefaultConsistentHash> f, String pool,
                     int owners, int segments, int variant, int[][] steps) {
      List<Address> all = POOLS.get(pool);
      StringJoiner in = new StringJoiner("|"), res = new StringJoiner("|");
      DefaultConsistentHash ch = null;
      for (int[] step : steps) {
         List<Address> members = new ArrayList<>();
         for (int i : step) members.add(all.get(i));
         float[] cf = factors(variant, step);
         StringJoiner idx = new StringJoiner(",");
         for (int i : step) idx.add(Integer.toString(i));
         in.add(idx + ";" + DistMembers.desc(cf));
         if (ch == null) {
            ch = f.create(owners, segments, members, DistMembers.capacities(members, cf));
            res.add(DistMembers.owners(ch, all));
         } else {
            DefaultConsistentHash updated = f.updateMembers(ch, members, DistMembers.capacities(members, cf));
            DefaultConsistentHash balanced = f.rebalance(updated);
            DefaultConsistentHash union = f.union(ch, updated);
            res.add(DistMembers.owners(updated, all) + "/" + DistMembers.owners(balanced, all) + "/"
                  + DistMembers.owners(union, all));
            ch = balanced;
         }
      }
      out.println("chain\t" + kind + "\t" + pool + "\t" + owners + "\t" + segments + "\t" + in + "\t" + res);
   }

   public static void main(String[] args) throws Exception {
      Salt.pin();
      Map<String, ConsistentHashFactory<DefaultConsistentHash>> factories = new LinkedHashMap<>();
      factories.put("sync", new SyncConsistentHashFactory());
      factories.put("topology", new TopologyAwareSyncConsistentHashFactory());
      factories.put("default", new DefaultConsistentHashFactory());
      try (PrintWriter out = new PrintWriter(args[0], "UTF-8")) {
         POOLS.forEach((name, members) -> out.println("pool\t" + name + "\t" + DistMembers.desc(members)));
         for (Map.Entry<String, ConsistentHashFactory<DefaultConsistentHash>> f : factories.entrySet()) {
            String kind = f.getKey();
            List<String> pools = kind.equals("topology")
                  ? List.of("sites", "racks", "machines", "one", "mixed") : List.of("plain", "persistent", "mixed");
            for (String pool : pools) {
               for (int owners = 1; owners <= 3; owners++) {
                  for (int variant = 0; variant <= 4; variant++) {
                     // capacity factors are exercised on one pool of each factory, to keep the file small
                     if (variant > 0 && !pool.equals("plain") && !pool.equals("mixed")) continue;
                     chain(out, kind, f.getValue(), pool, owners, 60, variant, CHAIN);
                  }
               }
               chain(out, kind, f.getValue(), pool, 2, 7, 0, CHAIN);
               chain(out, kind, f.getValue(), pool, 2, 256, 0, new int[][]{{0, 1, 2, 3, 4}, {0, 2, 3, 4, 5}});
               chain(out, kind, f.getValue(), pool, 1, 256, 0, new int[][]{{0, 1, 2}, {0, 1, 2, 3}});
            }
            // SyncConsistentHashFactory never ends on most of these
            for (int variant = 5; variant <= 7 && kind.equals("default"); variant++) {
               for (int owners = 1; owners <= 2; owners++) chain(out, kind, f.getValue(), "plain", owners, 60, variant, CHAIN);
            }
            int[] everyone = new int[24];
            for (int i = 0; i < everyone.length; i++) everyone[i] = i;
            chain(out, kind, f.getValue(), "big", 2, 256, 0, new int[][]{everyone, Arrays.copyOfRange(everyone, 3, 24)});
            chain(out, kind, f.getValue(), "big", 4, 60, 2, new int[][]{everyone, Arrays.copyOfRange(everyone, 0, 11)});
         }
      }
   }
}
