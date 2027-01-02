# Behaviour: Infinispan 14.0.35 to 15.0.19

What changed in the Java sources of the modules this crate ports, and what the crate did with it. Paths are under
`core/src/main/java/org/infinispan/`. The wire form (the marshaller, ProtoStream, the commands' fields) and the
consistent hashes are ported and verified apart from this list.

## Ported

| Java | Change | Here |
|---|---|---|
| `remoting/transport/jgroups/JGroupsTransport` | `receiveClusterView` rejects a view that is not newer than the installed one | `topology::jgroups_transport` |
| `notifications/cachelistener/CacheNotifierImpl`, `filter/CacheEventConverter` | `includeOldValue()`: a converter that says no gets events without the old value | `notify::filter`, `notify::cache_notifier` |
| `topology`, `statetransfer` | the two-phase rebalance and the `TRANSITORY` phase are gone | `topology::cache_topology` |
| `statetransfer`, `commands/statetransfer` | state is no longer pushed (scattered caches only) | `statetransfer` |

Not a change of 15, found while comparing: `RemoteGetSingleKeyCollector` fails a remote read on an exceptional or
unexpected answer. The port returned "no value"; it now returns the error (`cache::write_pipeline`).

## Not ported, and why

| Java | Change | Why |
|---|---|---|
| `interceptors`, `distribution`, `statetransfer`, `remoting`, `topology`, `notifications`, `container` | every hunk of scattered and biased-read support, removed in 15 | scattered caches were never ported |
| `topology/ClusterCacheStatus` | `setCurrentTopologyAsStable` moves its replicated-mode check | it guards persisted state, which is not ported |
| `topology/ClusterCacheStatus`, `RebalanceConfirmationCollector`, `TopologyManagementHelper`, `util/StaggeredRequest` | `synchronized` becomes `ReentrantLock` | Java virtual-thread concerns, no behaviour |
| `topology/LocalTopologyManagerImpl` | lifecycle check before running; a failed join throws `new CacheException(cause)` | component lifecycle and the Java exception type of a local call |
| `topology/ClusterTopologyManagerImpl` | log guards | no behaviour |
| `remoting/inboundhandler/TrianglePerCacheInboundInvocationHandler`, `DeliverOrder`, `interceptors/distribution/Triangle*`, `L1*`, `Tx*` | distributed and transactional write paths; new `DeliverOrder` values used only by them | the port is non-transactional `REPL_SYNC` |
| `remoting/rpc/RpcManagerImpl` | tracing spans and statistics | tracing and JMX are not ported |
| `remoting/transport/jgroups/JGroupsTransport` | the no-flow-control flag, `DATA_SOURCE`, telemetry, cross-site view and backup calls, `waitForView` removed | cross-site and telemetry are not ported; the rest is internal |
| `statetransfer/StateTransferManagerImpl` | which internal caches a zero-capacity node waits for (`GLOBAL_STATE_INTERNAL_CACHES`) | global state is not ported |
| `container/entries`, `container/offheap` | `isInvalidated`; off-heap layout | invalidation mode and off-heap storage are not ported |
| `container/impl/EntryFactoryImpl`, `interceptors/impl/EntryWrappingInterceptor` | `isolationLevel` is renamed `lockIsolationLevel` | configuration naming |
| `interceptors/impl/CallInterceptor` | a write that returns its entry returns a copy of it | returned entries (`putAsyncReturnEntry`) are not ported |
| `interceptors/locking/ClusteringDependentLogic`, `NotifyHelper` | created, removed and expired are read from the entry where it is notified | internal |
| `util/concurrent/locks` | `InfinispanLock` allocates less; pending-transaction waits removed | no behaviour; transactions |
| `cache/impl` | `Cache.query`, `AliasCache`; default metadata follows a changed configuration; `SimpleCacheImpl` expiry and visit listeners | query, aliases, runtime reconfiguration and simple (local) caches are not ported |
| `cache/impl/EncoderCache`, `DecoratedCache`, `InvocationHelper` | fewer future allocations; implicit-transaction rollback errors | no behaviour; transactions |
| `expiration` | `TimeoutException` moves to `commons` | Java packaging |
| `distribution/ch/impl` | immutable collections; `HashFunctionPartitioner` takes a bit mask, the same 31 bits for MurmurHash3 | no behaviour |
| `distribution/group` | `Grouper.computeGroup` default; `GroupFilter` removed | `Grouper` has no default to port and `GroupFilter` was never here |
| `factories/InterceptorChainFactory`, `EmptyConstructorNamedCacheFactory` | custom interceptors and scattered, biased and IRAC components are gone; a traced persistence manager | not ported: the port has no interceptor chain to configure, no stores and no cross-site |
| `factories/GlobalComponentRegistry`, `globalstate/GlobalConfigurationManagerImpl` | module command factories, `ensureComponentRunning`; `CONFIG` is registered from `postStart` | no module commands or component lifecycle here; the port registers `CONFIG` after the transport connects, as before |
| `configuration` | scattered and biased settings and invalidation batch size gone; cache `aliases`; `isolationLevel` renamed; the key partitioner is set up from the hash settings | none of these settings is ported; no default of a ported setting changed |
| `encoding` | identity comparisons of encoder classes; `ProtostreamTranscoder` clean-up | no transcoding here |
| `persistence`, `marshall/persistence` | traced persistence manager; a stored entry without metadata keeps no times; `persistence.core.proto` is declared proto2 | there are no stores; the declared syntax is what `protostream::persistence` writes (vectors) |
| `marshall/exts/CollectionExternalizer`, `MapExternalizer` | Java's immutable lists and maps are written as `ArrayList` and `HashMap` | the port sends no Java collections; decoding sees the same bytes as before |
| `commons/marshall/ProtoStreamMarshaller` | collection elements are wrapped (`wrapCollectionElements`) | already what the port does (`protostream::wrapped::Elements::Wrapped`) |
| `marshall/protostream/impl/SerializationContextRegistryImpl` | the common types are registered in every user context | a value crosses as the user marshaller's bytes (`UserValue`), and `protostream::types` has the types |

## Upstream tests of the ported classes

Re-read at 15.0.19: `AbstractClusterListenerTest` gains the three `testRemoveConverterEventRaised*` cases, ported.
`StateTransferFunctionalTest#testStateTransferException` now blocks the rebalance to force its timeout; the port keeps
delaying the state response, and asserts the same. The other changes to ported classes under `core` are test plumbing
(interceptor registration, constructor arguments, Java syntax).

## The cluster executor

`manager/ClusterExecutor` and `manager/impl/` are ported as `manager::ClusterExecutor`, with
`ReplicableRunnableCommand` and `ReplicableManagerFunctionCommand` byte for byte
(`tests/vectors/cluster_executor.hex`). What is not as in Java:

| Java | Here |
|---|---|
| a submitted object runs itself, and may be a serialized lambda | it is a message of the application's schema, registered as a `ManagerFunction` or a `Runnable` on the members that run it; a lambda is refused |
| a function runs as the submitter's `Subject` | there is no authorization: a command with a `Subject` is refused |
| a function may return any marshallable object | a value of the cache: a primitive or a user object; an `Address` or another internal type is not read |
| an answer with a type the submitter's schema lacks is not delivered, and the request times out | it reaches the consumer as the user object's bytes |
| a `TransportConfiguration` gives a node its site, rack and machine | `ClusterNode::start_with_topology` takes them (`TransportTopology`); a node started without has none, and `filter_targets_by_policy` fails on it |
| a `ReplicableManagerFunctionCommand` runs on the thread that delivered it; a `ReplicableRunnableCommand` goes to the blocking executor | both run on the runtime's blocking threads, under the blocking executor's bounds (`CacheManager::set_blocking_pool`) |
| when the blocking executor's threads and queue are full, the delivering thread runs the command itself (`BlockingRejectedExecutionHandler`), which slows delivery down | the command is refused with `CacheBackpressureFullException`, what that handler throws to a thread that may not block: the thread that reads from jgroups runs no command and waits for none |
| the submitter's own command takes the same executor | it runs on a blocking thread outside the bounds |

## A cluster with Java members

`make cluster` (`upstream-tools/cluster/cluster.py`, CI job `cluster`) runs one node of this crate and two
Infinispan 15.0.19.Final nodes on a `REPL_SYNC` cache: writes of each are read on all, members of both kinds join,
leave and are killed, coordinators included, and after every step all report one stable topology and hold every entry.
Each member also submits to the cluster executor: Keycloak's certificate reload notification (its type id and no
fields), a runnable, and functions that answer, fail and are unknown to a member. A Java member is refused by this
crate's node while its blocking executor is full, and reads the `CacheBackpressureFullException`. The same steps run on
a `DIST_SYNC` cache with two owners, where each entry must be on exactly two members. In further clusters a
`DIST_SYNC` cache has one owner; every member has a site, rack and machine, and each kind selects the other by every
`ClusterExecutionPolicy`; and entries are removed while a member of either kind joins.

## Where the port differs from Java

| Java | Here | Why |
|---|---|---|
| `commands/write/RemoveCommand.shouldReplicate`: a removal that finds nothing on the primary owner is not sent to the backups, a retried one (and a retried `computeIfPresent`) neither | a retried one is sent (`cache::write_pipeline`, `apply_on_primary`) | the new primary owner of a retried removal may have applied the first attempt as a backup, and another owner may not: not sent, that owner keeps the removed entry. The frames are the ones any removal uses |
| `ComputeCommand` of a `DIST_SYNC` cache: every backup owner gets the function and runs it. One that is still receiving the segment asks an owner for the value, and the primary owner, which has not waited for it, may already hold the function's result; one that applied the first attempt of a retried compute runs it again | when a backup owner does not read the segment yet, or the compute is retried, the primary owner sends what the function gave it as a plain write or removal (`cache::write_pipeline`, `compute_result`) | in Java that owner applies the function twice and keeps a value no other owner has, and state transfer leaves it, since a write during the transfer outranks the state. Java members read these frames as any write. In a `REPL_SYNC` cache a retried compute still sends the function, as in Java |
| `container/impl/DefaultSegmentedDataContainer.removeSegments` drops segments only in a distributed cache, so a replicated cache's member that a merge left out of the topology rejoins with its entries and receives the others' over them | it empties its container before it rejoins (`cache::write_pipeline`, `remove_segments_not`), so it ends with what the preferred partition holds | under the default merge policy (none) Java keeps on that member an entry the others removed during the split, a session that was logged out among them. The price is that an entry written only in the other partition is lost there too, where Java keeps it on that one member |

## Received messages

Java handles a message on the JGroups thread that delivers it, so a member that falls behind delays its senders
through that thread pool and flow control. Here the transport puts what it receives on a channel for the task that
routes it, and that channel has no bound: a bound would make the thread that reads from jgroups wait, or drop a
message already acknowledged. The routing task runs no command itself, it only decodes and starts them, so the
channel holds what that task has not reached yet. Of what it starts, the cluster executor's operations are bounded as
above; cache and topology commands are tasks of the runtime without a bound.
