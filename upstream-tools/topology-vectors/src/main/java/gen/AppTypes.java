package gen;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.infinispan.Cache;
import org.infinispan.context.Flag;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.protostream.GeneratedSchema;
import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;
import org.infinispan.protostream.annotations.ProtoSchema;
import org.infinispan.protostream.annotations.ProtoTypeId;

/** An application's schema, as one registers it: two messages, a bi-function, a predicate and the cluster
 * executor's operations, by type id. */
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

   /** What the cluster executor ran on this member, in order. */
   static final java.util.List<String> SEEN = java.util.Collections.synchronizedList(new java.util.ArrayList<>());

   /**
    * Keycloak 26.5.3's ReloadCertificateFunction on the wire: a message without fields under its type id
    * ({@code Marshalling.RELOAD_CERTIFICATE_FUNCTION}).
    */
   @ProtoTypeId(65615)
   public static final class ReloadCertificate implements Function<EmbeddedCacheManager, Void> {
      @ProtoFactory
      ReloadCertificate() {
      }

      @Override
      public Void apply(EmbeddedCacheManager manager) {
         SEEN.add("reload");
         return null;
      }
   }

   /** A Runnable. */
   @ProtoTypeId(100010)
   public static final class Record implements Runnable {
      @ProtoField(1)
      final String text;

      @ProtoFactory
      Record(String text) {
         this.text = text;
      }

      @Override
      public void run() {
         SEEN.add(text);
      }
   }

   /** Answers with the member's name and what it ran since the last time it was asked. */
   @ProtoTypeId(100011)
   public static final class Seen implements Function<EmbeddedCacheManager, String> {
      @ProtoFactory
      Seen() {
      }

      @Override
      public String apply(EmbeddedCacheManager manager) {
         synchronized (SEEN) {
            String answer = manager.getCacheManagerConfiguration().transport().nodeName() + "=" + String.join(",", SEEN);
            SEEN.clear();
            return answer;
         }
      }
   }

   @ProtoTypeId(100012)
   public static final class Fail implements Function<EmbeddedCacheManager, Void> {
      @ProtoField(1)
      final String message;

      @ProtoFactory
      Fail(String message) {
         this.message = message;
      }

      @Override
      public Void apply(EmbeddedCacheManager manager) {
         throw new IllegalStateException(message);
      }
   }

   /** A function only Java members have. */
   @ProtoTypeId(100013)
   public static final class Alien implements Function<EmbeddedCacheManager, Void> {
      @ProtoFactory
      Alien() {
      }

      @Override
      public Void apply(EmbeddedCacheManager manager) {
         return null;
      }
   }

   /** Entries whose item's name starts with a prefix: what {@code cache.entrySet().stream().filter} ships. */
   @ProtoTypeId(100005)
   public static final class EntryNamed implements Predicate<Map.Entry<Object, Item>> {
      @ProtoField(1)
      final String prefix;

      @ProtoFactory
      EntryNamed(String prefix) {
         this.prefix = prefix;
      }

      @Override
      public boolean test(Map.Entry<Object, Item> entry) {
         return entry.getValue().name.startsWith(prefix);
      }
   }

   /** An entry's key, or with {@code name} its item's name: a {@code map} of an entry stream. */
   @ProtoTypeId(100006)
   public static final class EntryPart implements Function<Map.Entry<Object, Item>, Object> {
      @ProtoField(number = 1, defaultValue = "false")
      final boolean name;

      @ProtoFactory
      EntryPart(boolean name) {
         this.name = name;
      }

      @Override
      public Object apply(Map.Entry<Object, Item> entry) {
         return name ? entry.getValue().name : entry.getKey();
      }
   }

   /** Keeps the value: the function of {@link Relifespan}'s {@code computeIfPresent}. */
   @ProtoTypeId(100020)
   public static final class Keep implements BiFunction<Object, Item, Item> {
      @ProtoFactory
      Keep() {
      }

      @Override
      public Item apply(Object key, Item existing) {
         return existing;
      }
   }

   /** Removes the key a stream gives it, as an application's {@code forEach} does. */
   @ProtoTypeId(100021)
   public static final class RemoveKey implements BiConsumer<Cache<Object, Item>, Object> {
      @ProtoFactory
      RemoveKey() {
      }

      @Override
      public void accept(Cache<Object, Item> cache, Object key) {
         cache.getAdvancedCache()
               .withFlags(Flag.ZERO_LOCK_ACQUISITION_TIMEOUT, Flag.FAIL_SILENTLY, Flag.IGNORE_RETURN_VALUES)
               .remove(key);
      }
   }

   /** Gives each entry a stream gives it a lifespan, by a {@code computeIfPresent} that keeps the value. */
   @ProtoTypeId(100022)
   public static final class Relifespan implements BiConsumer<Cache<Object, Item>, Map.Entry<Object, Item>> {
      @ProtoField(number = 1, defaultValue = "0")
      final long millis;

      @ProtoFactory
      Relifespan(long millis) {
         this.millis = millis;
      }

      @Override
      public void accept(Cache<Object, Item> cache, Map.Entry<Object, Item> entry) {
         cache.getAdvancedCache()
               .withFlags(Flag.ZERO_LOCK_ACQUISITION_TIMEOUT, Flag.FAIL_SILENTLY, Flag.IGNORE_RETURN_VALUES)
               .computeIfPresent(entry.getKey(), new Keep(), millis, TimeUnit.MILLISECONDS);
      }
   }

   /** Each character of a result as a string of its own: a {@code flatMap} of a stream. */
   @ProtoTypeId(100023)
   public static final class Letters implements Function<Object, Stream<Object>> {
      @ProtoFactory
      Letters() {
      }

      @Override
      public Stream<Object> apply(Object o) {
         return ((String) o).chars().mapToObj(c -> String.valueOf((char) c));
      }
   }

   /** How often each result occurs: the supplier of a {@code collect}'s collector. */
   @ProtoTypeId(100024)
   public static final class GroupAndCount implements Supplier<Collector<Object, ?, Map<Object, Long>>> {
      @ProtoFactory
      GroupAndCount() {
      }

      @Override
      public Collector<Object, ?, Map<Object, Long>> get() {
         return Collectors.groupingBy(Function.identity(), Collectors.counting());
      }
   }

   /** A {@code mapToInt}, an operation the port does not run. */
   @ProtoTypeId(100025)
   public static final class Length implements java.util.function.ToIntFunction<Object> {
      @ProtoFactory
      Length() {
      }

      @Override
      public int applyAsInt(Object o) {
         return ((String) o).length();
      }
   }

   @ProtoSchema(includeClasses = {Item.class, Key.class, Append.class, HasPrefix.class, ReloadCertificate.class,
         Record.class, Seen.class, Fail.class, Alien.class, EntryNamed.class, EntryPart.class, Keep.class,
         RemoveKey.class, Relifespan.class, Letters.class, GroupAndCount.class, Length.class},
         schemaFileName = "app.proto", schemaFilePath = "proto", schemaPackageName = "app", service = false)
   public interface AppSchema extends GeneratedSchema {
   }
}
