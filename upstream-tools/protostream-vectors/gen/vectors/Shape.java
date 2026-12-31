package vectors;

import org.infinispan.protostream.annotations.ProtoEnumValue;

/** An enum without a type id: wrapped by its type name. */
public enum Shape {
   @ProtoEnumValue(number = 0) SQUARE,
   @ProtoEnumValue(number = 5) CIRCLE
}
