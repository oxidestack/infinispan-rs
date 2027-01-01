package gen;

import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Predicate;

import org.infinispan.protostream.GeneratedSchema;
import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;
import org.infinispan.protostream.annotations.ProtoSchema;
import org.infinispan.protostream.annotations.ProtoTypeId;

/** An application's schema, as one registers it: two messages, a bi-function and a predicate, by type id. */
public final class AppTypes {

   @ProtoTypeId(100001)
   public static final class Item {
      @ProtoField(1)
      final String name;

      @ProtoField(number = 2, defaultValue = "0")
      final long version;

      @ProtoFactory
      Item(String name, long version) {
         this.name = name;
         this.version = version;
      }

      @Override
      public boolean equals(Object o) {
         return o instanceof Item && ((Item) o).version == version && Objects.equals(((Item) o).name, name);
      }

      @Override
      public int hashCode() {
         return Objects.hash(name, version);
      }
   }

   @ProtoTypeId(100002)
   public static final class Key {
      @ProtoField(1)
      final String id;

      @ProtoFactory
      Key(String id) {
         this.id = id;
      }

      @Override
      public boolean equals(Object o) {
         return o instanceof Key && ((Key) o).id.equals(id);
      }

      @Override
      public int hashCode() {
         return id.hashCode();
      }
   }

   /** Appends a suffix to the item and counts its versions; an empty suffix removes the entry. */
   @ProtoTypeId(100003)
   public static final class Append implements BiFunction<Object, Item, Item> {
      @ProtoField(1)
      final String suffix;

      @ProtoFactory
      Append(String suffix) {
         this.suffix = suffix;
      }

      @Override
      public Item apply(Object key, Item existing) {
         if (suffix.isEmpty()) return null;
         return existing == null ? new Item(suffix, 1) : new Item(existing.name + suffix, existing.version + 1);
      }
   }

   @ProtoTypeId(100004)
   public static final class HasPrefix implements Predicate<Item> {
      @ProtoField(1)
      final String prefix;

      @ProtoFactory
      HasPrefix(String prefix) {
         this.prefix = prefix;
      }

      @Override
      public boolean test(Item item) {
         return item.name.startsWith(prefix);
      }
   }

   @ProtoSchema(includeClasses = {Item.class, Key.class, Append.class, HasPrefix.class},
         schemaFileName = "app.proto", schemaFilePath = "proto", schemaPackageName = "app", service = false)
   public interface AppSchema extends GeneratedSchema {
   }
}
