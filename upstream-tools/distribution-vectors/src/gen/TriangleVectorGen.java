package gen;

import java.io.PrintWriter;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

import org.infinispan.commands.CommandInvocationId;
import org.infinispan.commands.triangle.BackupNoopCommand;
import org.infinispan.commands.triangle.BackupWriteCommand;
import org.infinispan.commands.triangle.PutMapBackupWriteCommand;
import org.infinispan.commands.remote.SingleRpcCommand;
import org.infinispan.commands.triangle.SingleKeyBackupWriteCommand;
import org.infinispan.commands.write.BackupMultiKeyAckCommand;
import org.infinispan.commands.write.ComputeCommand;
import org.infinispan.commands.write.ExceptionAckCommand;
import org.infinispan.commands.write.PutKeyValueCommand;
import org.infinispan.commands.write.PutMapCommand;
import org.infinispan.commands.write.RemoveCommand;
import org.infinispan.commands.write.ReplaceCommand;
import org.infinispan.commons.CacheException;
import org.infinispan.commons.TimeoutException;
import org.infinispan.context.impl.FlagBitSets;
import org.infinispan.metadata.EmbeddedMetadata;
import org.infinispan.metadata.Metadata;
import org.infinispan.statetransfer.OutdatedTopologyException;
import org.infinispan.util.ByteString;

/**
 * tests/vectors/dist_triangle.hex: `name TAB hex`, the commands of the triangle write path as the real GlobalMarshaller
 * writes them: the backup forms of every single-key write, the no-op backup and the two acks, and the forms of {@code putAll}. Every command has the
 * originator {@code Marshal.member(1)}, invocation id 42, topology 7, segment 3 and sequence 5.
 */
public class TriangleVectorGen {
   static final ByteString CACHE = ByteString.fromString("dist");

   interface Hex {
      String hex(Object o) throws Exception;
   }

   /** A remapping function of the application: opaque bytes of the user marshaller to the port. */
   static final class Suffix implements BiFunction<Object, Object, Object>, java.io.Serializable {
      private static final long serialVersionUID = 1L;

      @Override
      public Object apply(Object key, Object value) {
         return value;
      }
   }

   public static void main(String[] args) throws Exception {
      Salt.pin();
      org.infinispan.configuration.global.GlobalConfigurationBuilder g =
            new org.infinispan.configuration.global.GlobalConfigurationBuilder().nonClusteredDefault();
      g.serialization().marshaller(new org.infinispan.commons.marshall.JavaSerializationMarshaller()).allowList().addRegexp("gen.*");
      try (org.infinispan.manager.DefaultCacheManager cm = new org.infinispan.manager.DefaultCacheManager(g.build());
           PrintWriter out = new PrintWriter(args[0], "UTF-8")) {
         org.infinispan.marshall.core.GlobalMarshaller marshaller = (org.infinispan.marshall.core.GlobalMarshaller)
               org.infinispan.factories.GlobalComponentRegistry.of(cm).getComponent(
                     org.infinispan.commons.marshall.StreamingMarshaller.class,
                     org.infinispan.factories.KnownComponentNames.INTERNAL_MARSHALLER);
         cm.defineConfiguration("c", new org.infinispan.configuration.cache.ConfigurationBuilder().build());
         org.infinispan.AdvancedCache<Object, Object> cache = cm.<Object, Object>getCache("c").getAdvancedCache();
         BiFunction<Object, Object, Object> mapper = new org.infinispan.cache.impl.BiFunctionMapper(new Suffix(),
               cache.getKeyDataConversion(), cache.getValueDataConversion());
         Hex m = o -> {
            StringBuilder sb = new StringBuilder();
            for (byte x : marshaller.objectToByteBuffer(o)) sb.append(String.format("%02x", x));
            return sb.toString();
         };
         java.lang.reflect.Constructor<CommandInvocationId> c =
               CommandInvocationId.class.getDeclaredConstructor(org.infinispan.remoting.transport.Address.class, long.class);
         c.setAccessible(true);
         CommandInvocationId id = c.newInstance(Marshal.member(1), 42L);
         Metadata plain = new EmbeddedMetadata.Builder().build();
         Metadata mortal = new EmbeddedMetadata.Builder().lifespan(10, TimeUnit.SECONDS).build();
         long flags = FlagBitSets.IGNORE_RETURN_VALUES;

         SingleKeyBackupWriteCommand put = new SingleKeyBackupWriteCommand(CACHE);
         put.setPutKeyValueCommand(new PutKeyValueCommand("k", "v", false, false, plain, 3, flags, id));
         emit(out, m, "put", put);
         put = new SingleKeyBackupWriteCommand(CACHE);
         put.setPutKeyValueCommand(new PutKeyValueCommand("k", "v", false, false, mortal, 3, 0L, id));
         emit(out, m, "put:lifespan", put);

         SingleKeyBackupWriteCommand remove = new SingleKeyBackupWriteCommand(CACHE);
         remove.setRemoveCommand(new RemoveCommand("k", null, false, 3, 0L, id), false);
         emit(out, m, "remove", remove);
         SingleKeyBackupWriteCommand expired = new SingleKeyBackupWriteCommand(CACHE);
         expired.setRemoveCommand(new RemoveCommand("k", "v", false, 3, 0L, id), true);
         emit(out, m, "remove_expired", expired);

         SingleKeyBackupWriteCommand replace = new SingleKeyBackupWriteCommand(CACHE);
         replace.setReplaceCommand(new ReplaceCommand("k", "old", "new", false, plain, 3, 0L, id));
         emit(out, m, "replace", replace);

         SingleKeyBackupWriteCommand compute = new SingleKeyBackupWriteCommand(CACHE);
         compute.setComputeCommand(new ComputeCommand("k", mapper, false, 3, 0L, id, plain));
         emit(out, m, "compute", compute);
         compute = new SingleKeyBackupWriteCommand(CACHE);
         compute.setComputeCommand(new ComputeCommand("k", mapper, true, 3, 0L, id, plain));
         emit(out, m, "compute_if_present", compute);

         BackupNoopCommand noop = new BackupNoopCommand(CACHE);
         noop.setWriteCommand(new PutKeyValueCommand("k", "v", false, false, plain, 3, 0L, id));
         emit(out, m, "noop", noop);

         // putAll: the command an originator sends a primary owner, the primary's forwarded copy, the backup form of a
         // segment and the previous values a primary answers with
         java.util.Map<Object, Object> two = new java.util.LinkedHashMap<>();
         two.put("k", "v");
         two.put("k2", "v2");
         PutMapCommand putMap = new PutMapCommand(two, plain, flags, id);
         putMap.setTopologyId(7);
         out.println("put_map\t" + m.hex(new SingleRpcCommand(CACHE, putMap)));
         putMap = new PutMapCommand(two, mortal, 0L, id);
         putMap.setTopologyId(7);
         putMap.setForwarded(true);
         out.println("put_map:forwarded\t" + m.hex(new SingleRpcCommand(CACHE, putMap)));
         PutMapBackupWriteCommand putMapBackup = new PutMapBackupWriteCommand(CACHE);
         putMapBackup.setPutMapCommand(new PutMapCommand(two, plain, 0L, id), two.keySet());
         emit(out, m, "put_map_backup", putMapBackup);
         java.util.HashMap<Object, Object> previous = new java.util.HashMap<>();
         previous.put("k", "old");
         previous.put("k2", null);
         out.println("put_map:response\t" + m.hex(org.infinispan.remoting.responses.SuccessfulResponse.create(previous)));

         out.println("ack\t" + m.hex(new BackupMultiKeyAckCommand(CACHE, 42L, 3, 7)));
         out.println("exception_ack:timeout\t" + m.hex(new ExceptionAckCommand(CACHE, 42L, new TimeoutException("slow"), 7)));
         out.println("exception_ack:outdated\t" + m.hex(new ExceptionAckCommand(CACHE, 42L, OutdatedTopologyException.RETRY_NEXT_TOPOLOGY, 7)));
         out.println("exception_ack:cache\t" + m.hex(new ExceptionAckCommand(CACHE, 42L, new CacheException("boom"), 7)));
      }
   }

   static void emit(PrintWriter out, Hex m, String name, BackupWriteCommand c) throws Exception {
      java.lang.reflect.Field topology = BackupWriteCommand.class.getDeclaredField("topologyId");
      topology.setAccessible(true);
      topology.setInt(c, 7);
      c.setSegmentId(3);
      c.setSequence(5);
      out.println(name + "\t" + m.hex(c));
   }
}
