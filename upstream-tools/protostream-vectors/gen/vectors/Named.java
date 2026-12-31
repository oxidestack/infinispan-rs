package vectors;

import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;

/** A message without a type id: wrapped by its type name. */
public class Named {
   final String label;

   @ProtoFactory
   Named(String label) {
      this.label = label;
   }

   @ProtoField(1)
   String getLabel() {
      return label;
   }
}
