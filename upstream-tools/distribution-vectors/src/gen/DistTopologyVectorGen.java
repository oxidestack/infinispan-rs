package gen;

import java.io.PrintWriter;
import java.util.*;

import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.distribution.ch.ConsistentHash;
import org.infinispan.distribution.ch.ConsistentHashFactory;
import org.infinispan.distribution.ch.impl.DefaultConsistentHashFactory;
import org.infinispan.distribution.ch.impl.SyncConsistentHashFactory;
import org.infinispan.distribution.ch.impl.TopologyAwareSyncConsistentHashFactory;
import org.infinispan.remoting.transport.Address;
import org.infinispan.topology.CacheJoinInfo;
import org.infinispan.topology.CacheTopology;
import org.infinispan.topology.PersistentUUID;

/**
 * tests/vectors/dist_topology.hex: the join information and the topologies of a distributed cache as the real
 * GlobalMarshaller writes them.
 *
 * <pre>join TAB factory TAB segments TAB numOwners TAB capacity factor TAB persistent UUID TAB hex
 * topology TAB factory TAB phase TAB members TAB capacity factors TAB hex</pre>
 *
 * A topology's current hash places every member but the last, its pending one all of them, rebalanced.
 */
public class DistTopologyVectorGen {
   public static void main(String[] args) throws Exception {
      Salt.pin();
      try (Marshal m = new Marshal(); PrintWriter out = new PrintWriter(args[0], "UTF-8")) {
         Map<String, ConsistentHashFactory> factories = new LinkedHashMap<>();
         factories.put("default", new DefaultConsistentHashFactory());
         factories.put("sync", new SyncConsistentHashFactory());
         factories.put("topology", new TopologyAwareSyncConsistentHashFactory());
         for (var f : factories.entrySet()) {
            String kind = f.getKey();
            PersistentUUID id = (PersistentUUID) DistMembers.persistent(9);
            CacheJoinInfo join = new CacheJoinInfo(f.getValue(), 256, 2, 240_000L, CacheMode.DIST_SYNC, 1.5f, id,
                  Optional.empty());
            out.println("join\t" + kind + "\t256\t2\t1.5\t" + DistMembers.desc(id) + "\t" + m.hex(join));

            List<Address> members = new ArrayList<>();
            List<PersistentUUID> persistent = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
               members.add(kind.equals("topology") ? DistMembers.located(i, "s" + (i % 2), "r" + i, null)
                     : DistMembers.uuid(i));
               persistent.add((PersistentUUID) DistMembers.persistent(i));
            }
            emit(out, m, kind, f.getValue(), members, persistent, null);
            emit(out, m, kind, f.getValue(), members, persistent, new float[] {1f, 2f, 0.5f, 1f});
         }
      }
   }

   @SuppressWarnings("unchecked")
   static void emit(PrintWriter out, Marshal m, String kind, ConsistentHashFactory factory, List<Address> members,
         List<PersistentUUID> persistent, float[] cf) throws Exception {
      List<Address> old = new ArrayList<>(members.subList(0, members.size() - 1));
      Map<Address, Float> capacities = DistMembers.capacities(members, cf);
      ConsistentHash current = factory.create(2, 16, old,
            cf == null ? null : DistMembers.capacities(old, Arrays.copyOf(cf, old.size())));
      ConsistentHash pending = factory.rebalance(factory.updateMembers(current, members, capacities));
      ConsistentHash union = factory.union(current, pending);
      String prefix = "topology\t" + kind + "\t";
      String suffix = "\t" + DistMembers.desc(members) + "\t" + DistMembers.desc(cf) + "\t";
      out.println(prefix + "NO_REBALANCE" + suffix + m.hex(new CacheTopology(4, 1, current, null,
            CacheTopology.Phase.NO_REBALANCE, old, new ArrayList<>(persistent.subList(0, old.size())))));
      out.println(prefix + "READ_OLD_WRITE_ALL" + suffix + m.hex(new CacheTopology(5, 2, current, pending, union,
            CacheTopology.Phase.READ_OLD_WRITE_ALL, members, persistent)));
   }
}
