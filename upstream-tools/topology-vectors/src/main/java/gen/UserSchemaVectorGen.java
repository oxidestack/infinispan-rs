package gen;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.infinispan.Cache;
import org.infinispan.commands.VisitableCommand;
import org.infinispan.commands.remote.SingleRpcCommand;
import org.infinispan.commands.statetransfer.StateResponseCommand;
import org.infinispan.commands.write.*;
import org.infinispan.commons.hash.MurmurHash3;
import org.infinispan.commons.marshall.StreamingMarshaller;
import org.infinispan.commons.marshall.WrappedByteArray;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.container.entries.ImmortalCacheEntry;
import org.infinispan.container.entries.InternalCacheEntry;
import org.infinispan.container.versioning.IncrementableEntryVersion;
import org.infinispan.container.versioning.NumericVersion;
import org.infinispan.container.versioning.SimpleClusteredVersion;
import org.infinispan.context.InvocationContext;
import org.infinispan.factories.ComponentRegistry;
import org.infinispan.factories.GlobalComponentRegistry;
import org.infinispan.factories.KnownComponentNames;
import org.infinispan.interceptors.AsyncInterceptorChain;
import org.infinispan.interceptors.DDAsyncInterceptor;
import org.infinispan.interceptors.impl.VersionInterceptor;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.marshall.core.GlobalMarshaller;
import org.infinispan.marshall.protostream.impl.MarshallableUserObject;
import org.infinispan.marshall.protostream.impl.SerializationContextRegistry;
import org.infinispan.metadata.EmbeddedMetadata;
import org.infinispan.metadata.impl.PrivateMetadata;
import org.infinispan.protostream.ImmutableSerializationContext;
import org.infinispan.protostream.ProtobufUtil;
import org.infinispan.protostream.TagWriter;
import org.infinispan.protostream.impl.TagWriterImpl;
import org.infinispan.remoting.responses.ExceptionResponse;
import org.infinispan.statetransfer.StateChunk;
import org.infinispan.util.ByteString;

/**
 * tests/vectors/user_schema.hex: `label TAB value`. A cache manager with the ProtoStream user marshaller and the
 * schema of {@link AppTypes}: `object:` lines are the real GlobalMarshaller's bytes of an application object, command
 * lines the `SingleRpcCommand` of what the real cache API built, `result:` the value the function left behind,
 * `persistence:` a `persistence.core.proto` type as the persistence context wraps it, `segment:` a key's segment of
 * 256, `error:` the message of the exception an unregistered type id raises, `private:` commands, state and a value that
 * carry a PrivateMetadata, and `refused-*` a request's value a node without the schema cannot read and its answer.
 */
public class UserSchemaVectorGen {
   static GlobalMarshaller marshaller;
   static PrintWriter out;
   static String label;
   static final ByteString CACHE = ByteString.fromString("app");

   static String hex(byte[] b) {
      StringBuilder sb = new StringBuilder();
      for (byte x : b) sb.append(String.format("%02x", x));
      return sb.toString();
   }

   static void object(String name, Object o) throws Exception {
      out.println(name + "\t" + hex(marshaller.objectToByteBuffer(o)));
   }

   /** What the next captured command carries as its PrivateMetadata; null for none. */
   static PrivateMetadata attached;

   static void emit(VisitableCommand c) throws Throwable {
      if (attached != null) ((DataWriteCommand) c).setInternalMetadata(attached);
      ((org.infinispan.commands.TopologyAffectedCommand) c).setTopologyId(7);
      java.lang.reflect.Field f = AbstractDataWriteCommand.class.getDeclaredField("commandInvocationId");
      f.setAccessible(true);
      f.set(c, org.infinispan.commands.CommandInvocationId.generateId(Marshal.member(1)));
      object(label, new SingleRpcCommand(CACHE, (org.infinispan.commands.ReplicableCommand & org.infinispan.commands.VisitableCommand) c));
   }

   static class Capture extends DDAsyncInterceptor {
      @Override public Object visitPutKeyValueCommand(InvocationContext ctx, PutKeyValueCommand c) throws Throwable { emit(c); return invokeNext(ctx, c); }
      @Override public Object visitComputeCommand(InvocationContext ctx, ComputeCommand c) throws Throwable { emit(c); return invokeNext(ctx, c); }
      @Override public Object visitReplaceCommand(InvocationContext ctx, ReplaceCommand c) throws Throwable { if (attached != null) emit(c); return invokeNext(ctx, c); }
      @Override public Object visitRemoveCommand(InvocationContext ctx, RemoveCommand c) throws Throwable { if (attached != null) emit(c); return invokeNext(ctx, c); }
   }

   static <T> void persistence(ImmutableSerializationContext ctx, String name, T o) throws Exception {
      out.println("persistence:" + name + "\t" + hex(ProtobufUtil.toWrappedByteArray(ctx, o)));
   }

   static void unknown(ImmutableSerializationContext ctx, String name, String typeName) throws Exception {
      ByteArrayOutputStream b = new ByteArrayOutputStream();
      TagWriter w = TagWriterImpl.newInstance(ctx, b);
      if (typeName == null) w.writeUInt32(19, 999999);
      else w.writeString(16, typeName);
      w.writeBytes(17, new byte[0]);
      w.flush();
      out.println("unknown-type:" + name + "\t" + hex(b.toByteArray()));
      try {
         ProtobufUtil.fromWrappedByteArray(ctx, b.toByteArray());
         throw new AssertionError("no error");
      } catch (Exception e) {
         out.println("error:" + name + "\t" + e.getMessage());
      }
   }

   /**
    * What a node without the application's schema answers to the sender of {@code request}:
    * {@code JGroupsTransport.processRequest} catches what unmarshalling throws and sends it in an ExceptionResponse.
    */
   static void refused(String name, byte[] request, StreamingMarshaller without) throws Exception {
      out.println("refused-request:" + name + "\t" + hex(request));
      try {
         without.objectFromByteBuffer(request);
         throw new AssertionError("no error");
      } catch (Exception e) {
         out.println("refused-response:" + name + "\t" + hex(marshaller.objectToByteBuffer(new ExceptionResponse(e))));
      }
   }

   /** The user-object bytes of a WrappedMessage of the type name app.Missing, which no schema has. */
   static byte[] unknownName(ImmutableSerializationContext ctx) throws Exception {
      ByteArrayOutputStream b = new ByteArrayOutputStream();
      TagWriter w = TagWriterImpl.newInstance(ctx, b);
      w.writeString(16, "app.Missing");
      w.writeBytes(17, new byte[0]);
      w.flush();
      // MarshallableUserObject (type id 2) around it, as the GlobalMarshaller writes any user object
      ByteArrayOutputStream inner = new ByteArrayOutputStream();
      TagWriter i = TagWriterImpl.newInstance(ctx, inner);
      i.writeBytes(1, b.toByteArray());
      i.flush();
      ByteArrayOutputStream outer = new ByteArrayOutputStream();
      TagWriter o = TagWriterImpl.newInstance(ctx, outer);
      o.writeUInt32(19, 2);
      o.writeBytes(17, inner.toByteArray());
      o.flush();
      byte[] wrapped = outer.toByteArray();
      return ByteBuffer.allocate(5 + wrapped.length).put((byte) 5).putInt(wrapped.length).put(wrapped).array();
   }

   public static void main(String[] args) throws Throwable {
      Salt.pin();
      GlobalConfigurationBuilder g = new GlobalConfigurationBuilder().nonClusteredDefault();
      g.serialization().addContextInitializer(new AppSchemaImpl());
      try (PrintWriter pw = new PrintWriter(args[0], "UTF-8")) {
         out = pw;
         DefaultCacheManager cm = new DefaultCacheManager(g.build());
         GlobalComponentRegistry gcr = GlobalComponentRegistry.of(cm);
         marshaller = (GlobalMarshaller) gcr.getComponent(StreamingMarshaller.class, KnownComponentNames.INTERNAL_MARSHALLER);
         cm.defineConfiguration("c", new ConfigurationBuilder().build());
         Cache<Object, AppTypes.Item> cache = cm.getCache("c");
         ComponentRegistry.componentOf(cache, AsyncInterceptorChain.class).addInterceptorAfter(new Capture(), VersionInterceptor.class);

         AppTypes.Item item = new AppTypes.Item("apple", 3);
         AppTypes.Key key = new AppTypes.Key("user-1");
         object("object:item", item);
         object("object:item-default-version", new AppTypes.Item("", 0));
         object("object:item-long", new AppTypes.Item("x".repeat(200), Long.MAX_VALUE));
         object("object:key", key);
         object("object:append", new AppTypes.Append("-pie"));
         object("object:has-prefix", new AppTypes.HasPrefix("app"));

         label = "put:item";
         cache.put("k1", item);
         label = "put:user-key";
         cache.put(key, item);
         label = "compute:new";
         cache.compute("k2", new AppTypes.Append("-pie"));
         object("result:compute-new", cache.get("k2"));
         label = "compute:existing";
         cache.compute("k1", new AppTypes.Append("-pie"));
         object("result:compute-existing", cache.get("k1"));
         label = "compute:remove";
         cache.compute("k1", new AppTypes.Append(""));
         object("result:compute-remove", cache.get("k1"));

         for (String id : new String[] {"user-1", "user-2", "k", "a-longer-key"}) {
            int hash = MurmurHash3.getInstance().hash(new AppTypes.Key(id)) & Integer.MAX_VALUE;
            out.println("segment:" + id + "\t" + hash / (int) Math.ceil((double) (1L << 31) / 256));
         }

         SerializationContextRegistry registry = gcr.getComponent(SerializationContextRegistry.class);
         ImmutableSerializationContext p = registry.getPersistenceCtx();
         persistence(p, "wrapped-byte-array", new WrappedByteArray(new byte[] {1, 2, 3}));
         persistence(p, "wrapped-byte-array-empty", new WrappedByteArray(new byte[0]));
         persistence(p, "byte-string", ByteString.fromString("my-cache"));
         persistence(p, "user-object", new MarshallableUserObject<>(item));
         persistence(p, "numeric-version", new NumericVersion(7));
         persistence(p, "numeric-version-negative", new NumericVersion(-1));
         persistence(p, "clustered-version", new SimpleClusteredVersion(3, 9));
         persistence(p, "metadata", new EmbeddedMetadata.Builder().build());
         persistence(p, "metadata-versioned", new EmbeddedMetadata.Builder().version(new NumericVersion(5)).build());
         persistence(p, "metadata-lifespan", new EmbeddedMetadata.Builder().lifespan(10_000).version(new SimpleClusteredVersion(1, 2)).build());
         persistence(p, "metadata-max-idle", new EmbeddedMetadata.Builder().maxIdle(20_000).build());
         persistence(p, "metadata-expirable", new EmbeddedMetadata.Builder().lifespan(10_000).maxIdle(20_000).version(new NumericVersion(5)).build());
         persistence(p, "private-metadata-empty", PrivateMetadata.empty());
         persistence(p, "private-metadata-numeric", new PrivateMetadata.Builder().entryVersion(new NumericVersion(5)).build());
         persistence(p, "private-metadata-clustered", new PrivateMetadata.Builder().entryVersion(new SimpleClusteredVersion(3, 9)).build());
         unknown(p, "persistence", null);
         unknown(registry.getUserCtx(), "user", null);
         unknown(registry.getUserCtx(), "user-name", "app.Missing");
         for (Object[] v : new Object[][] {{"numeric", new NumericVersion(5)}, {"clustered", new SimpleClusteredVersion(3, 9)}}) {
            String kind = (String) v[0];
            attached = new PrivateMetadata.Builder().entryVersion((IncrementableEntryVersion) v[1]).build();
            label = "private:put-" + kind;
            cache.put("p1", item);
            label = "private:compute-" + kind;
            cache.compute("p1", new AppTypes.Append("-pie"));
            label = "private:replace-" + kind;
            cache.replace("p1", item);
            label = "private:remove-" + kind;
            cache.remove("p1");
            ImmortalCacheEntry entry = new ImmortalCacheEntry("p1", item);
            entry.setInternalMetadata(attached);
            List<InternalCacheEntry<?, ?>> entries = new ArrayList<>();
            entries.add(entry);
            List<StateChunk> chunks = new ArrayList<>();
            chunks.add(new StateChunk(11, entries, true));
            object("private:state-" + kind, new StateResponseCommand(CACHE, 7, chunks, true));
            object("private:value-" + kind, entry.toInternalCacheValue());
            attached = null;
         }

         DefaultCacheManager bare = new DefaultCacheManager(new GlobalConfigurationBuilder().nonClusteredDefault().build());
         StreamingMarshaller without = GlobalComponentRegistry.of(bare).getComponent(StreamingMarshaller.class, KnownComponentNames.INTERNAL_MARSHALLER);
         refused("value-by-id", marshaller.objectToByteBuffer(item), without);
         refused("value-by-name", unknownName(registry.getUserCtx()), without);
         bare.stop();
         cm.stop();
      }
   }
}
