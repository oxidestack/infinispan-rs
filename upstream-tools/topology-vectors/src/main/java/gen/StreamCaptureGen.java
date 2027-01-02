package gen;

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.function.Consumer;

import org.infinispan.Cache;
import org.infinispan.CacheStream;
import org.infinispan.stream.CacheCollectors;
import org.infinispan.commons.marshall.StreamingMarshaller;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.factories.GlobalComponentRegistry;
import org.infinispan.factories.KnownComponentNames;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.marshall.core.GlobalMarshaller;

/**
 * tests/vectors/stream.hex: `scenario/class TAB hex`, the commands and answers of streams over a DIST_SYNC cache of 8
 * segments and one owner, taken off the wire of two Java nodes by {@link Tap}. The first node runs every stream; the
 * entries are {@code k0..k11} with items named {@code v0..v11}. Addresses and request ids are the pair's own, so a new
 * capture differs and {@code --check} does not compare it.
 */
public class StreamCaptureGen {
   static GlobalMarshaller marshaller;
   static PrintWriter out;
   static Cache<Object, AppTypes.Item> cache;

   public static void main(String[] args) throws Exception {
      String hosts = "127.0.0.1[17773],127.0.0.1[17774]";
      DefaultCacheManager a = node(17773, hosts);
      cache = a.getCache("app");
      DefaultCacheManager b = node(17774, hosts);
      b.getCache("app");
      for (int i = 0; i < 12; i++) cache.put("k" + i, new AppTypes.Item("v" + i, 1));
      Thread.sleep(2000); // the last rebalance phase
      marshaller = (GlobalMarshaller) GlobalComponentRegistry.of(a)
            .getComponent(StreamingMarshaller.class, KnownComponentNames.INTERNAL_MARSHALLER);

      try (PrintWriter pw = new PrintWriter(args[0], "UTF-8")) {
         out = pw;
         scenario("count", () -> stream().count());
         scenario("count-filter", () -> stream().filter(new AppTypes.EntryNamed("v1")).count());
         scenario("count-filter-map", () -> stream().filter(new AppTypes.EntryNamed("v1")).map(new AppTypes.EntryPart(false)).count());
         scenario("iterate", () -> drain(stream().distributedBatchSize(2)));
         scenario("iterate-filter", () -> drain(stream().distributedBatchSize(2).filter(new AppTypes.EntryNamed("v1"))));
         scenario("iterate-filter-map-key", () -> drain(stream().distributedBatchSize(2)
               .filter(new AppTypes.EntryNamed("v1")).map(new AppTypes.EntryPart(false))));
         scenario("iterate-map-name", () -> drain(stream().distributedBatchSize(2).map(new AppTypes.EntryPart(true))));
         scenario("foreach-lifespan", () -> stream().filter(new AppTypes.EntryNamed("v1"))
               .forEach(new AppTypes.Relifespan(600_000)));
         scenario("foreach-remove", () -> stream().filter(new AppTypes.EntryNamed("v1"))
               .map(new AppTypes.EntryPart(false)).forEach(new AppTypes.RemoveKey()));
         for (int i = 0; i < 12; i++) cache.put("k" + i, new AppTypes.Item("v" + i, 1));
         scenario("collect", () -> stream().map(new AppTypes.EntryPart(true)).flatMap(new AppTypes.Letters())
               .collect(CacheCollectors.collector(new AppTypes.GroupAndCount())));
         scenario("collect-filter", () -> stream().filter(new AppTypes.EntryNamed("v1")).map(new AppTypes.EntryPart(true))
               .collect(CacheCollectors.collector(new AppTypes.GroupAndCount())));
         scenario("iterate-closed", () -> {
            try (CacheStream<?> s = stream().distributedBatchSize(1)) {
               s.iterator().next();
            }
         });
      }
      b.stop();
      a.stop();
   }

   static CacheStream<java.util.Map.Entry<Object, AppTypes.Item>> stream() {
      return cache.entrySet().stream();
   }

   static void drain(CacheStream<?> s) {
      try (s) {
         for (Iterator<?> i = s.iterator(); i.hasNext(); ) i.next();
      }
   }

   static void scenario(String name, Runnable run) throws Exception {
      Tap.RECEIVED.clear();
      run.run();
      Thread.sleep(300); // a cancel is not awaited
      for (byte[] bytes : Tap.RECEIVED) {
         // ID_INTERNAL, then CacheRpcCommandExternalizer or a response externalizer
         if (bytes.length < 3 || bytes[0] != 2) continue;
         Object o = marshaller.objectFromByteBuffer(bytes);
         String type = o.getClass().getSimpleName();
         if (o instanceof org.infinispan.remoting.responses.SuccessfulResponse<?> r && r.getResponseValue() != null) {
            type = r.getResponseValue().getClass().getSimpleName();
            if (!type.contains("Publisher") && !name.startsWith("collect")) continue;
         } else if (!type.contains("Publisher")) {
            continue;
         }
         StringBuilder sb = new StringBuilder();
         for (byte x : bytes) sb.append(String.format("%02x", x));
         out.println(name + "/" + type + "\t" + sb);
      }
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
      Path file = Files.createTempFile("stream-jgroups", ".xml");
      Files.writeString(file, xml);
      GlobalConfigurationBuilder g = GlobalConfigurationBuilder.defaultClusteredBuilder();
      g.transport().clusterName("stream").addProperty("configurationFile", file.toString());
      g.serialization().addContextInitializer(new AppSchemaImpl());
      DefaultCacheManager cm = new DefaultCacheManager(g.build());
      ConfigurationBuilder c = new ConfigurationBuilder();
      c.clustering().cacheMode(CacheMode.DIST_SYNC).hash().numOwners(1).numSegments(8);
      cm.defineConfiguration("app", c.build());
      return cm;
   }
}
