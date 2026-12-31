package gen;

import java.util.*;

import org.infinispan.distribution.ch.ConsistentHash;
import org.infinispan.remoting.transport.Address;
import org.infinispan.remoting.transport.jgroups.JGroupsAddress;
import org.infinispan.remoting.transport.jgroups.JGroupsTopologyAwareAddress;
import org.infinispan.topology.PersistentUUID;
import org.jgroups.util.ExtendedUUID;
import org.jgroups.util.UUID;
import org.jgroups.util.Util;

/**
 * Member pools and their text form. A member is {@code u:msb:lsb} (a JGroups UUID), {@code p:msb:lsb} (a
 * PersistentUUID) or {@code t:msb:lsb:site:rack:machine} (a topology-aware ExtendedUUID; {@code -} is an absent id).
 */
final class DistMembers {
   static long msb(int i) {
      return 0x6a09e667f3bcc908L * (i + 1) ^ (0x243f6a8885a308d3L >>> (i % 61));
   }

   static long lsb(int i) {
      return 0xbb67ae8584caa73bL * (i + 3) + i;
   }

   static Address uuid(int i) {
      return new JGroupsAddress(new UUID(msb(i), lsb(i)));
   }

   static Address persistent(int i) {
      return new PersistentUUID(msb(i), lsb(i));
   }

   static Address located(int i, String site, String rack, String machine) {
      ExtendedUUID u = new ExtendedUUID(msb(i), lsb(i));
      put(u, "site-id", site);
      put(u, "rack-id", rack);
      put(u, "machine-id", machine);
      return new JGroupsTopologyAwareAddress(u);
   }

   private static void put(ExtendedUUID u, String key, String value) {
      if (value != null) u.put(Util.stringToBytes(key), Util.stringToBytes(value));
   }

   private static String id(ExtendedUUID u, String key) {
      byte[] v = u.get(Util.stringToBytes(key));
      return v == null ? "-" : Util.bytesToString(v);
   }

   static String desc(Address a) {
      if (a instanceof PersistentUUID p) {
         return "p:" + p.getMostSignificantBits() + ":" + p.getLeastSignificantBits();
      }
      org.jgroups.Address j = ((JGroupsAddress) a).getJGroupsAddress();
      UUID u = (UUID) j;
      String bits = u.getMostSignificantBits() + ":" + u.getLeastSignificantBits();
      if (j instanceof ExtendedUUID e) {
         return "t:" + bits + ":" + id(e, "site-id") + ":" + id(e, "rack-id") + ":" + id(e, "machine-id");
      }
      return "u:" + bits;
   }

   static String desc(List<Address> members) {
      StringJoiner j = new StringJoiner(",");
      for (Address a : members) j.add(desc(a));
      return j.toString();
   }

   /** Per segment the owners as indices into {@code pool}, dot-joined; segments space-joined. */
   static String owners(ConsistentHash ch, List<Address> pool) {
      StringJoiner segments = new StringJoiner(" ");
      for (int s = 0; s < ch.getNumSegments(); s++) {
         StringJoiner o = new StringJoiner(".");
         for (Address a : ch.locateOwnersForSegment(s)) o.add(Integer.toString(pool.indexOf(a)));
         segments.add(o.toString());
      }
      return segments.toString();
   }

   static Map<Address, Float> capacities(List<Address> members, float[] cf) {
      if (cf == null) return null;
      Map<Address, Float> m = new HashMap<>();
      for (int i = 0; i < members.size(); i++) m.put(members.get(i), cf[i]);
      return m;
   }

   static String desc(float[] cf) {
      if (cf == null) return "-";
      StringJoiner j = new StringJoiner(",");
      for (float f : cf) j.add(Float.toString(f));
      return j.toString();
   }
}
