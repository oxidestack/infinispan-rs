package vectors;

import org.infinispan.protostream.GeneratedSchema;
import org.infinispan.protostream.annotations.ProtoSchema;
import org.infinispan.protostream.annotations.ProtoSyntax;
import org.infinispan.protostream.types.java.CommonTypes;

@ProtoSchema(syntax = ProtoSyntax.PROTO3, allowNullFields = true, dependsOn = CommonTypes.class,
      schemaPackageName = "vectors", schemaFileName = "vectors.proto",
      includeClasses = {Color.class, Shape.class, Named.class, Sample.class})
interface VectorSchema extends GeneratedSchema {
}
