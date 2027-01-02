package gen;

import java.io.PrintWriter;
import java.util.*;

import org.infinispan.distribution.ch.impl.DefaultConsistentHash;
import org.infinispan.distribution.ch.impl.DefaultConsistentHashFactory;
import org.infinispan.distribution.ch.impl.SyncConsistentHashFactory;
import org.infinispan.distribution.ch.impl.TopologyAwareSyncConsistentHashFactory;
import org.infinispan.remoting.transport.Address;

/**
 * tests/vectors/dist_wire.hex: bytes of the real GlobalMarshaller.
 *
 * <pre>address TAB member TAB hex
 * ch TAB name TAB members TAB capacity factors TAB numOwners TAB owners TAB hex
 * pair TAB name TAB hex        (a list holding one hash twice)</pre>
 */
public class DistWireVectorGen {
   public static void main(String[] args) throws Exception {
      Salt.pin();
      try (Marshal m = new Marshal(); PrintWriter out = new PrintWriter(args[0], "UTF-8")) {
         Address located = DistMembers.located(1, "s1", "r1", "m1");
         Address bare = DistMembers.located(2, null, null, null);
         for (Address a : List.of(DistMembers.uuid(0), located, bare, DistMembers.persistent(3))) {
            out.println("address\t" + DistMembers.desc(a) + "\t" + m.hex(a));
         }
         List<Address> plain = new ArrayList<>(), topo = new ArrayList<>(), persistent = new ArrayList<>();
         for (int i = 0; i < 4; i++) {
            plain.add(DistMembers.uuid(i));
            topo.add(DistMembers.located(i, "s" + (i % 2), "r" + i, null));
            persistent.add(DistMembers.persistent(i));
         }
         float[] cf = {1f, 2f, 0f, 0.5f};
         emit(out, m, "sync", plain, null, new SyncConsistentHashFactory().create(2, 16, plain, null));
         emit(out, m, "capacity", plain, cf,
               new SyncConsistentHashFactory().create(2, 16, plain, DistMembers.capacities(plain, cf)));
         emit(out, m, "topology", topo, null, new TopologyAwareSyncConsistentHashFactory().create(2, 16, topo, null));
         emit(out, m, "persistent", persistent, null, new DefaultConsistentHashFactory().create(3, 8, persistent, null));
         emit(out, m, "single", plain.subList(0, 1), null,
               new SyncConsistentHashFactory().create(2, 1, plain.subList(0, 1), null));
         List<Address> many = new ArrayList<>();
         for (int i = 0; i < 3; i++) many.add(DistMembers.uuid(i));
         emit(out, m, "segments256", many, null, new SyncConsistentHashFactory().create(2, 256, many, null));
         DefaultConsistentHash ch = new SyncConsistentHashFactory().create(2, 16, plain, null);
         out.println("pair\tsame\t" + m.hex(new ArrayList<>(List.of(ch, ch))));
      }
   }

   static void emit(PrintWriter out, Marshal m, String name, List<Address> members, float[] cf, DefaultConsistentHash ch)
         throws Exception {
      out.println("ch\t" + name + "\t" + DistMembers.desc(members) + "\t" + DistMembers.desc(cf) + "\t" + ch.getNumOwners()
            + "\t" + DistMembers.owners(ch, members) + "\t" + m.hex(ch));
   }
}
