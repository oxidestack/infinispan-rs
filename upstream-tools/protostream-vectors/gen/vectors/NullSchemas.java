package vectors;

import org.infinispan.protostream.GeneratedSchema;
import org.infinispan.protostream.annotations.ProtoSchema;
import org.infinispan.protostream.annotations.ProtoSyntax;
import org.infinispan.protostream.integrationtests.processor.marshaller.model.NullTestModel;
import org.infinispan.protostream.integrationtests.processor.marshaller.model.SimpleEnum;
import org.infinispan.protostream.integrationtests.processor.marshaller.model.SimpleRecord;

/** The schema with {@code allowNullFields} that {@code GeneratedMarshallerTest}, which needs JUnit, declares. */
final class NullSchemas {

   @ProtoSchema(allowNullFields = true, includeClasses = {NullTestModel.class, SimpleEnum.class, SimpleRecord.class},
         schemaPackageName = "allownulls", schemaFilePath = "proto", schemaFileName = "allownulls.proto",
         syntax = ProtoSyntax.PROTO3)
   interface Allow extends GeneratedSchema {
   }
}
