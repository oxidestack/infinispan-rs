package gen;

import java.io.PrintWriter;

import org.infinispan.commons.CacheConfigurationException;
import org.infinispan.commons.CacheException;
import org.infinispan.commons.CacheListenerException;
import org.infinispan.commons.IllegalLifecycleStateException;
import org.infinispan.commons.dataconversion.EncodingException;
import org.infinispan.commons.marshall.MarshallingException;
import org.infinispan.container.entries.ImmortalCacheValue;
import org.infinispan.container.entries.MortalCacheValue;
import org.infinispan.container.entries.TransientCacheValue;
import org.infinispan.container.entries.metadata.MetadataImmortalCacheValue;
import org.infinispan.container.entries.metadata.MetadataMortalCacheValue;
import org.infinispan.container.entries.metadata.MetadataTransientCacheValue;
import org.infinispan.container.entries.metadata.MetadataTransientMortalCacheValue;
import org.infinispan.container.versioning.NumericVersion;
import org.infinispan.metadata.EmbeddedMetadata;
import org.infinispan.metadata.Metadata;
import org.infinispan.remoting.responses.ExceptionResponse;
import org.infinispan.remoting.responses.SuccessfulResponse;
import org.infinispan.remoting.responses.UnsureResponse;

/**
 * tests/vectors/responses.hex: `label TAB hex`, the responses the real GlobalMarshaller writes for the exceptions of
 * every ThrowableExternalizer shape, for each InternalCacheValue class and for UnsureResponse.
 */
public class ResponseVectorGen {
   static PrintWriter out;
   static Marshal m;

   static void ex(String label, Exception e) throws Exception {
      out.println("ex:" + label + "\t" + m.hex(new ExceptionResponse(e)));
   }

   static void value(String label, Object v) throws Exception {
      out.println("icv:" + label + "\t" + m.hex(SuccessfulResponse.create(v)));
   }

   static Metadata versioned(long lifespan, long maxIdle) {
      return new EmbeddedMetadata.Builder().lifespan(lifespan).maxIdle(maxIdle).version(new NumericVersion(7)).build();
   }

   public static void main(String[] args) throws Exception {
      try (Marshal marshal = new Marshal(); PrintWriter writer = new PrintWriter(args[0], "UTF-8")) {
         m = marshal;
         out = writer;

         ex("cause-chain", new CacheException("outer", new org.infinispan.remoting.RemoteException("middle",
               new org.infinispan.remoting.transport.jgroups.SuspectException("inner"))));
         CacheException suppressed = new CacheException("outer");
         suppressed.addSuppressed(new CacheException("first"));
         suppressed.addSuppressed(new org.infinispan.commons.TimeoutException("second"));
         ex("suppressed", suppressed);
         CacheException both = new CacheException((String) null, new IllegalArgumentException("bad argument",
               new NullPointerException()));
         both.addSuppressed(new IllegalStateException("also", new RuntimeException("deeper")));
         ex("generic-cause-and-suppressed", both);
         ex("generic", new IllegalStateException("not running"));
         ex("all-owners-lost", org.infinispan.statetransfer.AllOwnersLostException.INSTANCE);
         ex("availability", new org.infinispan.partitionhandling.AvailabilityException());
         ex("configuration", new CacheConfigurationException("config"));
         ex("listener", new CacheListenerException("listener"));
         ex("unreachable", new org.infinispan.remoting.CacheUnreachableException("unreachable"));
         ex("concurrent-change", new org.infinispan.interceptors.distribution.ConcurrentChangeException());
         ex("container-full", new org.infinispan.interceptors.impl.ContainerFullException("full"));
         ex("deadlock", new org.infinispan.util.concurrent.locks.DeadlockDetectedException("deadlock"));
         ex("startup", new org.infinispan.manager.EmbeddedCacheManagerStartupException("startup"));
         ex("encoding", new EncodingException("encoding"));
         ex("incorrect-listener", new org.infinispan.notifications.IncorrectListenerException("incorrect"));
         ex("invalid-usage", new org.infinispan.InvalidCacheUsageException("usage"));
         ex("marshalling", new MarshallingException("marshalling"));
         ex("persistence", new org.infinispan.persistence.spi.PersistenceException("persistence"));
         ex("remote", new org.infinispan.remoting.RemoteException("remote", null));
         ex("rpc", new org.infinispan.remoting.RpcException("rpc"));
         ex("timeout", new java.util.concurrent.TimeoutException("timeout"));
         ex("user-functional", new org.infinispan.util.UserRaisedFunctionalException(new IllegalStateException("user")));
         ex("missing-members", new org.infinispan.topology.MissingMembersException("missing"));
         ex("illegal-lifecycle", new IllegalLifecycleStateException("stopped"));

         long time = 1_700_000_000_123L;
         long used = 1_700_000_000_456L;
         value("immortal", new ImmortalCacheValue("v"));
         value("mortal", new MortalCacheValue("v", time, 10_000L));
         value("transient", new TransientCacheValue("v", 20_000L, used));
         value("metadata-immortal", new MetadataImmortalCacheValue("v", versioned(-1, -1)));
         value("metadata-mortal", new MetadataMortalCacheValue("v", versioned(10_000L, -1), time));
         value("metadata-transient", new MetadataTransientCacheValue("v", versioned(-1, 20_000L), used));
         value("metadata-transient-mortal", new MetadataTransientMortalCacheValue("v", versioned(10_000L, 20_000L), time, used));

         out.println("resp:unsure\t" + m.hex(UnsureResponse.INSTANCE));
      }
   }
}
