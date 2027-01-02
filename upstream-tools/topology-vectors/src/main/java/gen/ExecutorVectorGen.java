package gen;

import java.io.PrintWriter;

import org.infinispan.commons.marshall.StreamingMarshaller;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.factories.GlobalComponentRegistry;
import org.infinispan.factories.KnownComponentNames;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.manager.impl.ReplicableManagerFunctionCommand;
import org.infinispan.manager.impl.ReplicableRunnableCommand;
import org.infinispan.remoting.responses.ExceptionResponse;
import org.infinispan.remoting.responses.SuccessfulResponse;

/**
 * tests/vectors/cluster_executor.hex: `label TAB value`, the real GlobalMarshaller's bytes of the cluster executor's two
 * commands with the operations of {@link AppTypes}, of the answers a member gives them, and of the answer of a member
 * that does not have the operation's type.
 */
public class ExecutorVectorGen {
   static StreamingMarshaller marshaller;
   static PrintWriter out;

   static byte[] emit(String name, Object o) throws Exception {
      byte[] b = marshaller.objectToByteBuffer(o);
      StringBuilder sb = new StringBuilder();
      for (byte x : b) sb.append(String.format("%02x", x));
      out.println(name + "\t" + sb);
      return b;
   }

   static StreamingMarshaller marshallerOf(DefaultCacheManager cm) {
      return GlobalComponentRegistry.of(cm).getComponent(StreamingMarshaller.class, KnownComponentNames.INTERNAL_MARSHALLER);
   }

   public static void main(String[] args) throws Exception {
      GlobalConfigurationBuilder g = new GlobalConfigurationBuilder().nonClusteredDefault();
      g.serialization().addContextInitializer(new AppSchemaImpl());
      try (PrintWriter pw = new PrintWriter(args[0], "UTF-8")) {
         out = pw;
         DefaultCacheManager cm = new DefaultCacheManager(g.build());
         DefaultCacheManager bare = new DefaultCacheManager(new GlobalConfigurationBuilder().nonClusteredDefault().build());
         marshaller = marshallerOf(cm);

         byte[] reload = emit("command:reload", new ReplicableManagerFunctionCommand(new AppTypes.ReloadCertificate(), null));
         emit("command:seen", new ReplicableManagerFunctionCommand(new AppTypes.Seen(), null));
         emit("command:fail", new ReplicableManagerFunctionCommand(new AppTypes.Fail("boom"), null));
         byte[] record = emit("command:record", new ReplicableRunnableCommand(new AppTypes.Record("hello")));

         emit("answer:null", null);
         emit("answer:string", SuccessfulResponse.create("java1=reload"));
         emit("answer:exception", new ExceptionResponse(new IllegalStateException("boom")));
         for (Object[] v : new Object[][] {{"reload", reload}, {"record", record}}) {
            try {
               marshallerOf(bare).objectFromByteBuffer((byte[]) v[1]);
               throw new AssertionError("no error");
            } catch (Exception e) {
               emit("refused:" + v[0], new ExceptionResponse(e));
            }
         }
         bare.stop();
         cm.stop();
      }
   }
}
