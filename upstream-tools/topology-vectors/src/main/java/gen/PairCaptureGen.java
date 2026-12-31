package gen;

import java.io.PrintWriter;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import org.infinispan.commons.marshall.StreamingMarshaller;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.factories.GlobalComponentRegistry;
import org.infinispan.factories.KnownComponentNames;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.marshall.core.GlobalMarshaller;

/**
 * tests/vectors/java_pair_topology.hex: `command:phase TAB hex`, the topology commands two Java nodes send each other
 * over TCP while the second one joins a REPL_SYNC cache, taken off the wire by {@link Tap}. The phase is what the
 * receiving Java node reads out of the bytes. Addresses are the pair's random ones, so a new capture differs.
 */
public class PairCaptureGen {
   public static void main(String[] args) throws Exception {
      String hosts = "127.0.0.1[17771],127.0.0.1[17772]";
      DefaultCacheManager a = node(17771, hosts);
      a.getCache("pair").put("k", "v");
      GlobalMarshaller marshaller = (GlobalMarshaller) GlobalComponentRegistry.of(a)
            .getComponent(StreamingMarshaller.class, KnownComponentNames.INTERNAL_MARSHALLER);
      Tap.RECEIVED.clear();
      DefaultCacheManager b = node(17772, hosts);
      b.getCache("pair");
      Thread.sleep(3000); // the last phase's update
      Map<String, byte[]> out = new LinkedHashMap<>();
      for (byte[] bytes : Tap.RECEIVED) {
         // ID_INTERNAL, ReplicableCommandExternalizer
         if (bytes.length < 5 || bytes[0] != 2 || bytes[1] != 31) continue;
         Object command = marshaller.objectFromByteBuffer(bytes);
         String name = command.getClass().getSimpleName();
         if (!name.startsWith("Rebalance") && !name.startsWith("TopologyUpdate")) continue;
         if (name.equals("RebalanceStartCommand") || name.equals("TopologyUpdateCommand")) {
            Field cache = field(command.getClass(), "cacheName");
            if (!"pair".equals(cache.get(command).toString())) continue;
            name += ":" + field(command.getClass(), "phase").get(command);
         }
         out.putIfAbsent(name, bytes);
      }
      try (PrintWriter pw = new PrintWriter(args[0], "UTF-8")) {
         out.forEach((label, bytes) -> {
            StringBuilder sb = new StringBuilder();
            for (byte x : bytes) sb.append(String.format("%02x", x));
            pw.println(label + "\t" + sb);
         });
      }
      b.stop();
      a.stop();
   }

   static Field field(Class<?> c, String name) throws NoSuchFieldException {
      for (; c != null; c = c.getSuperclass()) {
         try {
            Field f = c.getDeclaredField(name);
            f.setAccessible(true);
            return f;
         } catch (NoSuchFieldException e) {
            // a superclass's field
         }
      }
      throw new NoSuchFieldException(name);
   }

   static DefaultCacheManager node(int port, String hosts) throws Exception {
      String xml = "<config xmlns=\"urn:org:jgroups\">\n"
            + " <TCP bind_addr=\"127.0.0.1\" bind_port=\"" + port + "\" port_range=\"0\"/>\n"
            + " <TCPPING initial_hosts=\"" + hosts + "\" port_range=\"0\"/>\n"
            + " <pbcast.NAKACK2 use_mcast_xmit=\"false\"/>\n"
            + " <UNICAST3/>\n"
            + " <pbcast.STABLE/>\n"
            + " <pbcast.GMS print_local_addr=\"false\" join_timeout=\"3000\"/>\n"
            + " <FRAG2/>\n"
            + " <gen.Tap/>\n"
            + "</config>\n";
      Path file = Files.createTempFile("pair-jgroups", ".xml");
      Files.writeString(file, xml);
      GlobalConfigurationBuilder g = GlobalConfigurationBuilder.defaultClusteredBuilder();
      g.transport().clusterName("pair").addProperty("configurationFile", file.toString());
      DefaultCacheManager cm = new DefaultCacheManager(g.build());
      ConfigurationBuilder c = new ConfigurationBuilder();
      c.clustering().cacheMode(CacheMode.REPL_SYNC);
      cm.defineConfiguration("pair", c.build());
      return cm;
   }
}
