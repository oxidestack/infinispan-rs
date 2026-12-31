package gen;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.jgroups.Message;
import org.jgroups.stack.Protocol;
import org.jgroups.util.MessageBatch;

/** The top protocol of a node's JGroups stack: keeps the payload of every message the node receives. */
public class Tap extends Protocol {
   public static final List<byte[]> RECEIVED = new CopyOnWriteArrayList<>();

   static void keep(Message m) {
      if (m.hasArray() && m.getLength() > 0)
         RECEIVED.add(java.util.Arrays.copyOfRange(m.getArray(), m.getOffset(), m.getOffset() + m.getLength()));
   }

   @Override
   public Object up(Message msg) {
      keep(msg);
      return up_prot.up(msg);
   }

   @Override
   public void up(MessageBatch batch) {
      for (Message m : batch) keep(m);
      up_prot.up(batch);
   }
}
