package vectors;

import org.infinispan.protostream.annotations.ProtoEnumValue;
import org.infinispan.protostream.annotations.ProtoTypeId;

/** An enum with a numeric type id. */
@ProtoTypeId(70001)
public enum Color {
   @ProtoEnumValue(number = 0) RED,
   @ProtoEnumValue(number = 1) GREEN
}
