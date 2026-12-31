package gen;

import java.lang.reflect.Field;

import sun.misc.Unsafe;

/**
 * The JDK picks the iteration order of its immutable maps and sets (`Map.copyOf`, `List.of`'s siblings) from a random
 * per-JVM salt, and Infinispan 15 marshals a consistent hash's capacity map in that order. Pinning the salt makes the
 * vectors reproducible: the bytes are still the unmodified marshaller's, in one of the orders a real node may send.
 */
public final class Salt {
   @SuppressWarnings("removal")
   public static void pin() throws Exception {
      Field u = Unsafe.class.getDeclaredField("theUnsafe");
      u.setAccessible(true);
      Unsafe unsafe = (Unsafe) u.get(null);
      Class<?> immutable = Class.forName("java.util.ImmutableCollections");
      Field salt = immutable.getDeclaredField("SALT32L");
      unsafe.putLong(unsafe.staticFieldBase(salt), unsafe.staticFieldOffset(salt), 0x9E3779B9L);
      Field reverse = immutable.getDeclaredField("REVERSE");
      unsafe.putBoolean(unsafe.staticFieldBase(reverse), unsafe.staticFieldOffset(reverse), false);
   }
}
