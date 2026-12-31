package vectors;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.infinispan.protostream.Message;
import org.infinispan.protostream.UnknownFieldSet;
import org.infinispan.protostream.annotations.ProtoField;
import org.infinispan.protostream.annotations.ProtoTypeId;
import org.infinispan.protostream.descriptors.Type;

/** A generated message as a PROTO3, allowNullFields schema writes it, keeping unknown fields. */
@ProtoTypeId(70002)
public class Sample implements Message {
   @ProtoField(1) String text;
   @ProtoField(2) Integer boxedInt;
   @ProtoField(value = 3, defaultValue = "0") int plainInt;
   @ProtoField(4) Long boxedLong;
   @ProtoField(value = 5, defaultValue = "false") boolean flag;
   @ProtoField(6) Boolean boxedFlag;
   @ProtoField(7) byte[] blob;
   @ProtoField(8) UUID id;
   @ProtoField(9) Color color;
   @ProtoField(10) List<String> names;
   @ProtoField(value = 11, mapImplementation = LinkedHashMap.class) Map<String, UUID> sessions;
   @ProtoField(value = 12, defaultValue = "0") double ratio;
   @ProtoField(value = 13, type = Type.SINT64, defaultValue = "0") long signed;

   private UnknownFieldSet unknown;

   @Override
   public UnknownFieldSet getUnknownFieldSet() {
      return unknown;
   }

   @Override
   public void setUnknownFieldSet(UnknownFieldSet unknownFieldSet) {
      this.unknown = unknownFieldSet;
   }

   static Sample full() {
      Sample s = new Sample();
      s.text = "h\u00e9llo";
      s.boxedInt = -1;
      s.plainInt = 300;
      s.boxedLong = Long.MIN_VALUE;
      s.flag = true;
      s.boxedFlag = false;
      s.blob = new byte[] {0, 1, -1};
      s.id = new UUID(0x0123456789abcdefL, 0xfedcba9876543210L);
      s.color = Color.GREEN;
      s.names = new ArrayList<>(List.of("a", ""));
      s.sessions = new LinkedHashMap<>();
      s.sessions.put("c1", new UUID(1, 2));
      s.sessions.put("", new UUID(-1, -2));
      s.ratio = 1.5;
      s.signed = -3;
      return s;
   }

   static Sample zeroed() {
      Sample s = new Sample();
      s.text = "";
      s.boxedInt = 0;
      s.boxedLong = 0L;
      s.boxedFlag = false;
      s.blob = new byte[0];
      s.color = Color.RED;
      s.names = new ArrayList<>();
      s.sessions = new LinkedHashMap<>();
      return s;
   }
}
