package gen;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Arrays;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.infinispan.Cache;
import org.infinispan.CacheStream;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.context.Flag;
import org.infinispan.factories.GlobalComponentRegistry;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.manager.ClusterExecutionPolicy;
import org.infinispan.manager.ClusterExecutor;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.topology.CacheTopology;

/**
 * One Infinispan 15.0.19.Final member of the mixed cluster:
 * {@code ClusterMember <stack file> <cluster> <name> [<owners> [<site> <rack> <machine>]]}, a cache "repl" (REPL_SYNC
 * or, with a number of owners that is not 0, DIST_SYNC) with the schema of {@link AppTypes} and the ProtoStream user
 * marshaller. It prints
 * {@code JOINED} once the cache is started and then answers one line per command on stdin (cluster.py names them).
 * The Rust member, examples/cluster_node.rs, speaks the same lines.
 */
public class ClusterMember {
    static final String CACHE = "repl";

    public static void main(String[] args) throws Exception {
        GlobalConfigurationBuilder g = GlobalConfigurationBuilder.defaultClusteredBuilder();
        g.transport().clusterName(args[1]).nodeName(args[2]).addProperty("configurationFile", args[0]);
        int owners = args.length > 3 ? Integer.parseInt(args[3]) : 0;
        if (args.length > 4) g.transport().siteId(args[4]).rackId(args[5]).machineId(args[6]);
        g.serialization().addContextInitializer(new AppSchemaImpl());
        DefaultCacheManager cm = new DefaultCacheManager(g.build());
        ConfigurationBuilder c = new ConfigurationBuilder();
        c.clustering().cacheMode(owners > 0 ? CacheMode.DIST_SYNC : CacheMode.REPL_SYNC).remoteTimeout(30000)
                .stateTransfer().timeout(60000);
        if (owners > 0) c.clustering().hash().numOwners(owners);
        cm.defineConfiguration(CACHE, c.build());
        Cache<Object, AppTypes.Item> cache = cm.getCache(CACHE);
        say("JOINED");

        // Reads of this member's own copy: what state transfer and replication left here, with no remote get.
        Cache<Object, AppTypes.Item> local = cache.getAdvancedCache().withFlags(Flag.CACHE_MODE_LOCAL);
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
        Held held = null;
        for (String line; (line = in.readLine()) != null; ) {
            String[] p = line.split(" ");
            try {
                switch (p[0]) {
                    case "put" -> say("OK " + name(cache.put(key(p[1]), new AppTypes.Item(p[2], 1))));
                    case "remove" -> say("OK " + name(cache.remove(key(p[1]))));
                    case "compute" -> say("OK " + name(cache.compute(key(p[1]), new AppTypes.Append(p[2]))));
                    case "alien" -> {
                        // HasPrefix is in this member's schema and not in the Rust member's; a key whose primary is
                        // the Rust member, so the value arrives there and nowhere else
                        String k = p[1] + "-0";
                        for (int i = 1; !cache.getAdvancedCache().getDistributionManager().getCacheTopology()
                                .getDistribution(k).primary().toString().startsWith("rs"); i++) k = p[1] + "-" + i;
                        try {
                            ((Cache<Object, Object>) (Cache) cache).put(k, new AppTypes.HasPrefix("x"));
                            say("OK accepted");
                        } catch (Exception e) {
                            say("OK refused " + unknownTypeId(e));
                        }
                    }
                    case "get" -> say("VALUE " + name(local.get(key(p[1]))));
                    case "fill" -> {
                        for (int i = 0; i < Integer.parseInt(p[2]); i++) cache.put(key(p[1] + i), new AppTypes.Item("v" + i, 1));
                        say("OK");
                    }
                    case "fillall" -> {
                        cache.putAll(batch(p[1], Integer.parseInt(p[2])));
                        say("OK");
                    }
                    case "refill" -> {
                        // the values are written again as they are, so each previous one is the one being written
                        var entries = batch(p[1], Integer.parseInt(p[2]));
                        var previous = cache.getAdvancedCache().getAndPutAll(entries);
                        say("OK " + entries.entrySet().stream().filter(e -> e.getValue().name.equals(name(previous.get(e.getKey())))).count());
                    }
                    case "read" -> say("VALUE " + name(cache.get(key(p[1]))));
                    case "checkr" -> {
                        int n = Integer.parseInt(p[2]), bad = 0;
                        for (int i = 0; i < n; i++) if (!("v" + i).equals(name(cache.get(key(p[1] + i))))) bad++;
                        say("BAD " + bad);
                    }
                    case "owners" -> say("OWNERS " + cache.getAdvancedCache().getDistributionManager().getCacheTopology()
                            .getDistribution(key(p[1])).writeOwners().stream().map(Object::toString)
                            .collect(java.util.stream.Collectors.joining(" ")));
                    case "check" -> {
                        int n = Integer.parseInt(p[2]), bad = 0;
                        for (int i = 0; i < n; i++) if (!("v" + i).equals(name(local.get(key(p[1] + i))))) bad++;
                        say("BAD " + bad);
                    }
                    case "stream" -> {
                        try (var s = stream(cache, p[2], p[3])) {
                            if (p[1].equals("count")) {
                                say("OK " + s.count());
                            } else {
                                Held all = new Held(s.iterator());
                                all.read(Integer.MAX_VALUE);
                                say("OK " + all.count + " " + all.hash);
                            }
                        }
                    }
                    case "unknownop" -> {
                        var lengths = stream(cache, "-", "name").mapToInt(new AppTypes.Length());
                        try {
                            say("OK answered " + (p[1].equals("count") ? lengths.count() : java.util.stream.StreamSupport
                                    .intStream(java.util.Spliterators.spliteratorUnknownSize(lengths.iterator(), 0), false).count()));
                        } catch (RuntimeException e) {
                            say("OK refused");
                        }
                    }
                    case "collect" -> {
                        var groups = stream(cache, p[1], "name").flatMap(new AppTypes.Letters())
                                .collect(org.infinispan.stream.CacheCollectors.collector(new AppTypes.GroupAndCount()));
                        say("OK " + groups.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue()).sorted()
                                .collect(java.util.stream.Collectors.joining(",")));
                    }
                    case "foreach" -> {
                        var s = cache.entrySet().stream().distributedBatchSize(7).filter(new AppTypes.EntryNamed(p[2]));
                        if (p[1].equals("remove")) s.map(new AppTypes.EntryPart(false)).forEach(new AppTypes.RemoveKey());
                        else s.forEach(new AppTypes.Relifespan(Long.parseLong(p[3])));
                        say("OK");
                    }
                    case "sopen" -> {
                        held = new Held(stream(cache, p[1], p[2]).iterator());
                        held.read(50);
                        say("OK " + held.count);
                    }
                    case "sdrain" -> {
                        held.read(Integer.MAX_VALUE);
                        say("OK " + held.count + " " + held.hash);
                        held = null;
                    }
                    case "size" -> say("SIZE " + cache.getAdvancedCache().getDataContainer().size());
                    case "view" -> say("VIEW " + cm.getMembers().size());
                    case "topology" -> {
                        CacheTopology t = GlobalComponentRegistry.of(cm).getLocalTopologyManager().getCacheTopology(CACHE);
                        say("TOPOLOGY " + t.getTopologyId() + " " + t.getPhase() + " " + t.getMembers().size() + " "
                                + t.getCurrentCH().getRoutingTableAsString().hashCode());
                    }
                    case "reload" -> say("OK " + collect(cm.executor(), new AppTypes.ReloadCertificate()));
                    case "record" -> {
                        cm.executor().submit(new AppTypes.Record(p[1])).get(30, TimeUnit.SECONDS);
                        say("OK");
                    }
                    case "seen" -> say("OK " + collect(cm.executor(), new AppTypes.Seen()));
                    case "fail" -> say("OK " + collect(cm.executor(), new AppTypes.Fail(p[1])));
                    case "alienfn" -> say("OK " + collect(cm.executor(), new AppTypes.Alien()));
                    case "burst" -> {
                        // two runnables for one member at once, which it holds for as long as it runs one
                        ClusterExecutor there = cm.executor().filterTargets(a -> a.toString().startsWith(p[1]));
                        CompletableFuture<Void> first = there.submit(new AppTypes.Record("hold"));
                        CompletableFuture<Void> second = there.submit(new AppTypes.Record("hold"));
                        say("OK " + Stream.of(first, second).map(ClusterMember::outcome).sorted().collect(Collectors.joining(";")));
                    }
                    case "where" -> {
                        String seen = collect(cm.executor().filterTargets(ClusterExecutionPolicy.valueOf(p[1])), new AppTypes.Seen());
                        say("OK " + Arrays.stream(seen.split(";")).map(s -> s.split("=")[0]).collect(Collectors.joining(";")));
                    }
                    case "leave" -> {
                        cm.stop();
                        say("LEFT");
                        System.exit(0);
                    }
                    default -> say("ERROR unknown command " + p[0]);
                }
            } catch (Exception e) {
                say("ERROR " + e);
                e.printStackTrace();
            }
        }
    }

    /** Submits {@code function} to every member and joins, sorted, what each answered or failed with. */
    static <V> String collect(ClusterExecutor executor, Function<? super EmbeddedCacheManager, V> function) throws Exception {
        Queue<String> answers = new ConcurrentLinkedQueue<>();
        executor.submitConsumer(function, (address, value, t) -> {
            if (t == null) answers.add(String.valueOf(value));
            else if (String.valueOf(t.getMessage()).contains("Unknown type id")) answers.add("unknown:" + unknownTypeId(t));
            else answers.add(t.getClass().getSimpleName() + ":" + t.getMessage());
        }).get(30, TimeUnit.SECONDS);
        return answers.stream().sorted().collect(Collectors.joining(";"));
    }

    /** How a submission ended: {@code ran}, or the class of what it failed with. */
    static String outcome(CompletableFuture<Void> submission) {
        try {
            submission.get(30, TimeUnit.SECONDS);
            return "ran";
        } catch (ExecutionException e) {
            return e.getCause().getClass().getSimpleName();
        } catch (Exception e) {
            return e.toString();
        }
    }

    /** {@code cache.entrySet().stream()}, filtered on the values' prefix or {@code -}, mapped to {@code key}, {@code name} or {@code -}. */
    @SuppressWarnings("unchecked")
    static CacheStream<Object> stream(Cache<Object, AppTypes.Item> cache, String filter, String map) {
        CacheStream<java.util.Map.Entry<Object, AppTypes.Item>> s = cache.entrySet().stream().distributedBatchSize(7);
        if (!filter.equals("-")) s = s.filter(new AppTypes.EntryNamed(filter));
        return map.equals("-") ? (CacheStream<Object>) (CacheStream<?>) s : s.map(new AppTypes.EntryPart(map.equals("name")));
    }

    /** How many results an iteration gave, and the sum of their hash codes. */
    static final class Held {
        final java.util.Iterator<Object> results;
        int count, hash;

        Held(java.util.Iterator<Object> results) {
            this.results = results;
        }

        void read(int n) {
            for (int i = 0; i < n && results.hasNext(); i++) {
                Object r = results.next();
                String s = r instanceof java.util.Map.Entry<?, ?> e ? written(e.getKey()) + "=" + name((AppTypes.Item) e.getValue()) : written(r);
                count++;
                hash += s.hashCode();
            }
        }
    }

    static String written(Object o) {
        return o instanceof AppTypes.Key k ? "@" + k.id : (String) o;
    }

    /** {@code <prefix>0}.. with the values {@code fill} writes. */
    static java.util.Map<Object, AppTypes.Item> batch(String prefix, int n) {
        var entries = new java.util.HashMap<Object, AppTypes.Item>();
        for (int i = 0; i < n; i++) entries.put(key(prefix + i), new AppTypes.Item("v" + i, 1));
        return entries;
    }

    /** The type id an "Unknown type id" refusal names, wherever in {@code e}'s causes it is; else {@code e}. */
    static String unknownTypeId(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            String m = String.valueOf(t.getMessage());
            int at = m.indexOf("Unknown type id : ");
            if (at >= 0) return m.substring(at + 18).split("\\D")[0];
        }
        return e.toString();
    }

    /** A key written as {@code @id} is the registered message Key, any other a string. */
    static Object key(String k) {
        return k.startsWith("@") ? new AppTypes.Key(k.substring(1)) : k;
    }

    static String name(AppTypes.Item item) {
        return item == null ? "null" : item.name;
    }

    static void say(String line) {
        System.out.println(line);
        System.out.flush();
    }
}
