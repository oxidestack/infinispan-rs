# Upstream test inventory

The port's originals keep their tests in Infinispan 15.0.19.Final (`upstream/core/src/test`,
`upstream/commons/all/src/test`) and ProtoStream 5.0.14.Final (`upstream-protostream/*/src/test`). This page lists every
Java file of those trees, says whether this port owes it, and where it stands.

A class is **in scope** when it exercises a part the port is to have: the cache manager and its configuration (XML
included), the non-transactional `LOCAL`, `DIST_SYNC` and `REPL_SYNC` cache modes, consistent hashing, topology,
rebalance and state transfer, marshalling and ProtoStream, expiration and eviction, listeners, key groups and key
affinity, functional commands, distributed streams, the cluster executor, health and statistics. That is what a
Keycloak 26.5.3 embedded cache and mock-server's replicated cache reach. In scope is not the same as ported: the code
still behaves as Infinispan 14.0.35, and most of the list below is `not yet`.

**State**, for a class in scope: `ported`, every method in scope runs here as upstream writes it; `adapted`, every one
runs, at least one of them differently (`tests/upstream_map.tsv` says how); `partial k/n`; `not yet`; `no test methods`
(a class that declares none, such as a subclass that only reruns its parent's methods in another mode). A method counts
once, in the class that declares it: a subclass that reruns it in another cache mode adds nothing.

A class is named by its tree (`core`, `commons`, `protostream/<module>`) and its path below `org/infinispan`
(`org/infinispan/commons` for `commons`, `org/infinispan/protostream` for ProtoStream's `core`, `types` and
`integrationtests`).

## The tally

`make tally` runs `cargo test`, prints per class the methods in scope, ported, adapted, not yet, passed, failed and
skipped, with the totals, and fails on a test `tests/upstream_map.tsv` does not name. CI runs it on every push. It
needs the sources: `git submodule update --init`.

- A new test gets a line in `tests/upstream_map.tsv`: `ported` or `adapted` with the upstream `Class#method`, or
  `own` for a test with no upstream original. `ported` means the same scenario and assertions; anything else is
  `adapted` and says what differs. A test that only shares a subject with an upstream method is `own`. Where two classes
  share a file name, write as much of the path as tells them apart (`impl/DefaultConsistentHashFactoryTest#...`).
- `python3 tools/tally/tally.py --write-states` then rewrites the state column here.
- A method of a class in scope that this port does not owe goes into the last table, with its reason. Such methods
  have been sorted out only for the classes the port has tests of, and for the few others listed there: whoever ports a
  class adds the ones it finds.


## core

| Class | Scope | State | Reason |
|---|---|---|---|
| `core/affinity/impl/BaseFilterKeyAffinityServiceTest` | in | no test methods | key affinity service |
| `core/affinity/impl/BaseKeyAffinityServiceTest` | in | no test methods | key affinity service |
| `core/affinity/impl/ConcurrentStartupTest` | in | not yet | key affinity service |
| `core/affinity/impl/FilteredKeyAffinityServiceTest` | in | not yet | key affinity service |
| `core/affinity/impl/KeyAffinityServiceShutdownTest` | in | not yet | key affinity service |
| `core/affinity/impl/KeyAffinityServiceTest` | in | not yet | key affinity service |
| `core/affinity/impl/LocalKeyAffinityServiceTest` | in | not yet | key affinity service |
| `core/api/APINonTxOffHeapTest` | out | - | off-heap storage |
| `core/api/APINonTxTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/AbstractRepeatableReadIsolationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/AsyncAPITest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/AsyncWithTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/BaseCacheAPIOptimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/BaseCacheAPIPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/ByteArrayCacheTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/CacheAPITest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/CacheAliasTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/CacheClusterJoinTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/ClearTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/ConcurrentOperationsStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/api/ConcurrentOperationsTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/ConditionalOperationPrimaryOwnerFailTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/ConditionalOperationsConcurrentOptimisticStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/api/ConditionalOperationsConcurrentOptimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/ConditionalOperationsConcurrentPessimisticStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/api/ConditionalOperationsConcurrentPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/ConditionalOperationsConcurrentStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/api/ConditionalOperationsConcurrentTest` | in | adapted | cache operations (the Cache API and its flags) |
| `core/api/ConditionalOperationsConcurrentWriteSkewStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/api/ConditionalOperationsConcurrentWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/DistributedOptimisticRepeatableReadIsolationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/DistributedPessimisticRepeatableReadIsolationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/ForceWriteLockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/GetOnRemovedKeyTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/IgnoreReturnValueForConditionalOperationsTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/MetadataAPIDefaultExpiryTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/MetadataAPIDistTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/MetadataAPITest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/MixedModeTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/NonDuplicateModificationTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/ParallelCacheStartTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/RepeatableReadRemoteGetCountTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/ReplaceWithValueChangedTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/ReplicatedOptimisticRepeatableReadIsolationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/ReplicatedPessimisticRepeatableReadIsolationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/SimpleCacheTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/SimpleConditionalOperationTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/SizeOptimizationTests` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/SkipLockingTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/StartCacheFromListenerTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/StaticCacheAliasTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/TerminatedCacheTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/TxCacheAndAsyncOpsTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/batch/AbstractBatchTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/batch/BatchWithCustomTMTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/batch/BatchWithTMTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/batch/BatchWithoutTMTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/batch/LockInBatchTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/flags/DecoratedCacheTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/flags/FlagsEnabledTest` | out | - | persistence stores |
| `core/api/flags/NonTxFlagsEnabledTest` | out | - | persistence stores |
| `core/api/lazy/LazyCacheAPITest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/mvcc/LockAssert` | out | - | shared base or helper of other classes, no test method of its own |
| `core/api/mvcc/LockPerEntryTest` | in | not yet | cache operations (the Cache API and its flags) |
| `core/api/mvcc/LockTestBase` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/mvcc/PutForExternalReadInvTest` | out | - | putForExternalRead, part of the invalidation and second-level-cache use of Infinispan |
| `core/api/mvcc/PutForExternalReadLockCleanupTest` | out | - | putForExternalRead, part of the invalidation and second-level-cache use of Infinispan |
| `core/api/mvcc/PutForExternalReadTest` | out | - | putForExternalRead, part of the invalidation and second-level-cache use of Infinispan |
| `core/api/mvcc/read_committed/CacheAPIOptimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/mvcc/read_committed/CacheAPIPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/mvcc/read_committed/ReadCommittedLockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/mvcc/repeatable_read/CacheAPIOptimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/mvcc/repeatable_read/CacheAPIPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/mvcc/repeatable_read/RepeatableReadLockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/mvcc/repeatable_read/WriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/api/mvcc/repeatable_read/WriteSkewWithPersistenceTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/commands/CommandIdUniquenessTest` | in | not yet | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/commands/GetAllCacheNotFoundResponseTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/commands/GetAllCommandNodeCrashTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/commands/GetAllCommandStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/commands/GetAllCommandTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/commands/PutMapCommandNonTxTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/commands/PutMapCommandStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/commands/PutMapCommandTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/commands/StressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/commands/module/TestGlobalConfiguration` | out | - | shared base or helper of other classes, no test method of its own |
| `core/commands/module/TestGlobalConfigurationBuilder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/commands/module/TestGlobalConfigurationSerializer` | out | - | shared base or helper of other classes, no test method of its own |
| `core/commands/module/TestModuleCommandExtensions` | out | - | shared base or helper of other classes, no test method of its own |
| `core/commands/module/TestModuleLifecycle` | out | - | shared base or helper of other classes, no test method of its own |
| `core/commons/marshall/AdaptiveBufferSizePredictorTest` | in | not yet | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/commons/marshall/PojoWithAttributes` | out | - | shared base or helper of other classes, no test method of its own |
| `core/commons/marshall/PojoWithSerializeWith` | out | - | shared base or helper of other classes, no test method of its own |
| `core/configuration/ConfigurationCompatibilityTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `core/configuration/ConfigurationConversionTest` | in | not yet | cache manager and cache configuration |
| `core/configuration/ConfigurationOverrideTest` | in | not yet | cache manager and cache configuration |
| `core/configuration/ConfigurationUnitTest` | in | not yet | cache manager and cache configuration |
| `core/configuration/DifferentCacheModesTest` | in | not yet | cache manager and cache configuration |
| `core/configuration/EvictionConfigurationTest` | in | not yet | expiration, eviction and the data container |
| `core/configuration/HashConfigurationBuilderTest` | in | not yet | cache manager and cache configuration |
| `core/configuration/PersistentConfigurationMatchesTest` | in | not yet | cache manager and cache configuration |
| `core/configuration/QueryableDataContainer` | out | - | shared base or helper of other classes, no test method of its own |
| `core/configuration/StringPropertyReplacementTest` | in | not yet | XML configuration |
| `core/configuration/TransactionalCacheConfigTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/configuration/TxManagerLookupConfigTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/configuration/UpdatableConfigurationTest` | in | not yet | cache manager and cache configuration |
| `core/configuration/XSiteFileParsing2Test` | out | - | cross-site replication |
| `core/configuration/XSiteFileParsing3Test` | out | - | cross-site replication |
| `core/configuration/XSiteFileParsingTest` | out | - | cross-site replication |
| `core/configuration/XSiteInlineConfigFileParsingTest` | out | - | cross-site replication |
| `core/configuration/XSiteParsingTest` | out | - | cross-site replication |
| `core/configuration/XSiteStateTransferFileParsingTest` | out | - | cross-site replication |
| `core/configuration/cache/IndexingConfigurationBuilderTest` | out | - | indexing and query |
| `core/configuration/cache/L1ConfigurationBuilderTest` | out | - | L1 cache |
| `core/configuration/cache/MemoryConfigurationTest` | in | not yet | expiration, eviction and the data container |
| `core/configuration/clone/GlobalTracingConfigCloneTest` | out | - | metrics export and tracing |
| `core/configuration/module/Attribute` | out | - | shared base or helper of other classes, no test method of its own |
| `core/configuration/module/Element` | out | - | shared base or helper of other classes, no test method of its own |
| `core/configuration/module/ExtendedParserTest` | out | - | the Java module and custom command extension points |
| `core/configuration/module/ModuleConfigurationTest` | out | - | the Java module and custom command extension points |
| `core/configuration/module/MyModuleConfiguration` | out | - | shared base or helper of other classes, no test method of its own |
| `core/configuration/module/MyModuleConfigurationBuilder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/configuration/module/MyParserExtension` | out | - | shared base or helper of other classes, no test method of its own |
| `core/configuration/parsing/ConfigurationBuilderHolderTest` | in | not yet | XML configuration |
| `core/configuration/parsing/JsonParsingTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `core/configuration/parsing/LegacyXmlFileParsingTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `core/configuration/parsing/SFSToSIFSMigratorTest` | out | - | persistence stores |
| `core/configuration/parsing/UnifiedXmlFileParsingTest` | in | not yet | XML configuration |
| `core/configuration/parsing/XmlFileParsingTest` | in | not yet | XML configuration |
| `core/configuration/parsing/YamlParsingTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `core/configuration/serializer/AbstractConfigurationSerializerTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `core/configuration/serializer/ConfigurationSerializerTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `core/conflict/impl/BaseMergePolicyTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/ConflictManagerTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/CrashedNodeDuringConflictResolutionTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/DenyReadWriteRemoveAllTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/MergePolicyCustomTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/MergePolicyPreferredAlwaysTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/MergePolicyPreferredNonNullTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/MergePolicyRemoveAllTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/MultipleCachesDuringConflictResolutionTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/OperationsDuringMergeConflictTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/StateReceiverTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/conflict/impl/TxConflictResolutionTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/container/SimpleDataContainerTest` | in | not yet | expiration, eviction and the data container |
| `core/container/impl/DefaultSegmentedDataContainerTest` | in | not yet | expiration, eviction and the data container |
| `core/container/offheap/KeyGenerator` | out | - | shared base or helper of other classes, no test method of its own |
| `core/container/offheap/OffHeapBoundedMemoryTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapBoundedMultiNodeTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapBoundedSingleNodeStressTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapBoundedSingleNodeTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapConcurrentMapTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapMultiNodeStressTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapMultiNodeTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapSingleNodeExpirationEvictionTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapSingleNodeStressTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapSingleNodeTest` | out | - | off-heap storage |
| `core/container/offheap/OffHeapSizeTest` | out | - | off-heap storage |
| `core/container/offheap/UnpooledOffHeapMemoryAllocatorTest` | out | - | off-heap storage |
| `core/container/versioning/AbstractClusteredWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/DistL1WriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/DistWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/LocalWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/NumericVersionGeneratorTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/RecoveryEnabledWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/ReplWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/SimpleConditionalOperationsWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/TopologyIracVersionUnitTest` | out | - | cross-site replication |
| `core/container/versioning/TransactionalLocalWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/VersionedConditionalOperationsTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/VersionedDistStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/VersionedReplStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/container/versioning/WriteSkewConsistencyTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/context/FlagBitsetTest` | in | not yet | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/context/InvocationContextTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/context/MarshalledValueContextTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/context/impl/SingleKeyNonTxInvocationContextTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/dataconversion/Compression` | out | - | shared base or helper of other classes, no test method of its own |
| `core/dataconversion/DataConversionTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/dataconversion/FooBarTranscoder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/dataconversion/GzipEncoder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/dataconversion/ObjectXMLTranscoder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/dataconversion/ProtostreamJsonTranscoderTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/dataconversion/ProtostreamTranscoderTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/dataconversion/TestXMLParser` | out | - | shared base or helper of other classes, no test method of its own |
| `core/dataconversion/TranscoderRegistrationTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/dataconversion/impl/JavaSerializationTranscoderTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/distribution/AsyncAPITxSyncDistTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/BaseDistFunctionalTest` | in | no test methods | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/BaseDistStoreTest` | out | - | persistence stores |
| `core/distribution/BaseDistSyncL1Test` | out | - | L1 cache |
| `core/distribution/BlockingInterceptor` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/CacheStoppedDuringReadTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/ConcurrentStartWithReplTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/ConsistentHashPerfTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/distribution/DisabledL1Test` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/DisabledL1WithRetValsTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/DistAsyncFuncTest` | out | - | asynchronous cache modes (REPL_ASYNC, DIST_ASYNC) |
| `core/distribution/DistServerBackupWriteResponseTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/DistSkipRemoteLookupBatchingTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/DistSkipRemoteLookupTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/DistStorePreloadTest` | out | - | persistence stores |
| `core/distribution/DistStoreTxDisjointSetTest` | out | - | persistence stores |
| `core/distribution/DistSyncFuncTest` | in | partial 12/16 | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/DistSyncL1FuncTest` | out | - | L1 cache |
| `core/distribution/DistSyncL1PassivationFuncTest` | out | - | persistence stores |
| `core/distribution/DistSyncL1PessimisticFuncTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/DistSyncStoreNotSharedTest` | out | - | persistence stores |
| `core/distribution/DistSyncStoreSharedTest` | out | - | persistence stores |
| `core/distribution/DistSyncTx1PCL1FuncTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/DistSyncTxCommitDiffThreadTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/DistSyncTxFuncTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/DistSyncTxL1FuncTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/DistSyncTxStoreSharedTest` | out | - | persistence stores |
| `core/distribution/DistSyncTxUnsafeFuncTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/DistSyncUnsafeFuncTest` | in | no test methods | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/DistributionTestHelper` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/HashFunctionComparisonTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/distribution/IllegalMonitorTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/InvalidationFailureTest` | out | - | L1 cache |
| `core/distribution/InvalidationNoReplicationNoTxTest` | out | - | L1 cache |
| `core/distribution/InvalidationNoReplicationTest` | out | - | L1 cache |
| `core/distribution/MagicKey` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/MagicKeyTest` | out | - | tests upstream's own test framework |
| `core/distribution/MulticastInvalidationFuncTest` | out | - | L1 cache |
| `core/distribution/MultipleNodesLeavingTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/PessimisticDistSyncTxStoreSharedTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/PutMapReturnValueTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/RemoteGetFailureTest` | in | partial 6/7 | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/RemoteGetPerfTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/distribution/RemoteGetTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/SingleOwnerAndAsyncMethodsTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/SingleOwnerAndAsyncMethodsWithTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/SingleOwnerTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/TestAddress` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/TestTopologyAwareAddress` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/TriangleExceptionDuringMarshallingTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/TriangleOrderManagerTest` | in | ported | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/UnicastInvalidationFuncTest` | out | - | L1 cache |
| `core/distribution/UnknownCacheStartTest` | in | not yet | cache manager and cache configuration |
| `core/distribution/ZeroCapacityAdministrationTest` | out | - | cluster-wide cache administration at run time |
| `core/distribution/ZeroCapacityNodeTest` | in | partial 3/7 | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/ch/AffinityPartitionerTest` | in | not yet | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/ch/BaseCHPersistenceTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/distribution/ch/CapacityFactorsFunctionalTest` | in | adapted | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/ch/DefaultConsistentHashPersistenceTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/distribution/ch/ReplicatedConsistentHashFactoryTest` | in | ported | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/ch/ReplicatedConsistentHashPersistenceTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/distribution/ch/SyncConsistentHashFactoryKeyDistributionTest` | in | adapted | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/ch/SyncConsistentHashPersistenceTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/distribution/ch/TopologyAwareSyncConsistentHashFactoryKeyDistributionTest` | in | no test methods | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/ch/impl/DefaultConsistentHashFactoryTest` | in | ported | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/ch/impl/SyncConsistentHashFactoryTest` | in | ported | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/groups/BaseUtilGroupTest` | in | no test methods | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/groups/GetGroupKeysTest` | in | not yet | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/groups/GroupedKey` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/groups/GroupsChFunctionalTest` | in | partial 2/3 | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/groups/KXGrouper` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/groups/TransactionalGetGroupKeysTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/groups/WriteSkewGetGroupKeysTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/rehash/BaseTxStateTransferOverwriteTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/rehash/ConcurrentJoinTest` | in | no test methods | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/ConcurrentNonOverlappingLeaveTest` | in | no test methods | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/ConcurrentOverlappingLeaveTest` | in | no test methods | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/ConsistencyStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/distribution/rehash/DataLossOnJoinOneOwnerTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/DistributionRehashSCI` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/rehash/L1StateTransferRemovesValueTest` | out | - | L1 cache |
| `core/distribution/rehash/NonTxBackupOwnerBecomingPrimaryOwnerTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/NonTxJoinerBecomingBackupOwnerTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/NonTxOriginatorBecomingPrimaryOwnerTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/NonTxPrimaryOwnerBecomingNonOwnerTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/NonTxPrimaryOwnerLeavingTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/NonTxPutIfAbsentDuringJoinStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/distribution/rehash/NonTxPutIfAbsentDuringLeaveStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/distribution/rehash/NonTxStateTransferOverwritingValue2Test` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/OngoingTransactionsAndJoinTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/rehash/OptimisticPrimaryOwnerCrashDuringPrepareTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/rehash/PessimisticStateTransferLocksTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/rehash/RehashAfterJoinWithPreloadTest` | out | - | persistence stores |
| `core/distribution/rehash/RehashAfterPartitionMergeTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/RehashCompletedOnJoinTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/RehashLeaveTestBase` | out | - | shared base or helper of other classes, no test method of its own |
| `core/distribution/rehash/RehashStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/distribution/rehash/RehashTestBase` | in | partial 1/2 | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/RehashWithL1Test` | out | - | L1 cache |
| `core/distribution/rehash/RehashWithSharedStoreTest` | out | - | persistence stores |
| `core/distribution/rehash/SharedStoreInvalidationDuringRehashTest` | out | - | persistence stores |
| `core/distribution/rehash/SingleJoinTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/SingleLeaveTest` | in | no test methods | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/StateResponseOrderingTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/StateTransferOverwriteTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/rehash/StateTransferOverwritingValueTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/TxL1StateTransferOverwriteTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/rehash/TxNonL1StateTransferOverwriteTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/rehash/WorkDuringJoinTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/WriteOperationDuringLeaverTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/distribution/rehash/XAResourceAdapter` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/distribution/topologyaware/TopologyAwareChFunctionalTest` | in | adapted | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/topologyaware/TopologyAwareConsistentHashFactoryTest` | in | adapted | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/topologyaware/TopologyAwareDistAsyncFuncTest` | out | - | asynchronous cache modes (REPL_ASYNC, DIST_ASYNC) |
| `core/distribution/topologyaware/TopologyAwareDistSyncUnsafeFuncTest` | in | no test methods | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/topologyaware/TopologyAwareStateTransferTest` | in | adapted | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/topologyaware/TopologyAwareSyncConsistentHashFactoryTest` | in | no test methods | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/topologyaware/TopologyInfoBroadcastNoRehashTest` | in | no test methods | consistent hashing, partitioning, key groups and topology awareness |
| `core/distribution/topologyaware/TopologyInfoBroadcastTest` | in | adapted | consistent hashing, partitioning, key groups and topology awareness |
| `core/encoding/impl/StorageConfigurationManagerTest` | in | not yet | cache manager and cache configuration |
| `core/eviction/impl/DeadlockClusteredCachesTest` | in | not yet | expiration, eviction and the data container |
| `core/eviction/impl/EvictionDuringBatchTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/eviction/impl/EvictionFunctionalTest` | in | not yet | expiration, eviction and the data container |
| `core/eviction/impl/EvictionWithConcurrentOperationsTest` | out | - | persistence stores |
| `core/eviction/impl/EvictionWithPassivationAndConcurrentOperationsTest` | out | - | persistence stores |
| `core/eviction/impl/EvictionWithPassivationTest` | out | - | persistence stores |
| `core/eviction/impl/ExceptionEvictionTest` | out | - | eviction by memory size or by exception; only the max-count bound with removal is ported |
| `core/eviction/impl/ExpensiveEvictionTest` | in | not yet | expiration, eviction and the data container |
| `core/eviction/impl/ManualEvictionWithConcurrentOperationsInBackupOwnerTest` | in | not yet | expiration, eviction and the data container |
| `core/eviction/impl/ManualEvictionWithConcurrentOperationsInPrimaryOwnerTest` | in | not yet | expiration, eviction and the data container |
| `core/eviction/impl/ManualEvictionWithPassivationAndConcurrentOperationsInBackupOwnerTest` | out | - | persistence stores |
| `core/eviction/impl/ManualEvictionWithPassivationAndConcurrentOperationsInPrimaryOwnerTest` | out | - | persistence stores |
| `core/eviction/impl/ManualEvictionWithPassivationAndSizeBasedAndConcurrentOperationsInBackupOwnerTest` | out | - | persistence stores |
| `core/eviction/impl/ManualEvictionWithPassivationAndSizeBasedAndConcurrentOperationsInPrimaryOwnerTest` | out | - | persistence stores |
| `core/eviction/impl/ManualEvictionWithSizeBasedAndConcurrentOperationsInBackupOwnerTest` | in | no test methods | expiration, eviction and the data container |
| `core/eviction/impl/ManualEvictionWithSizeBasedAndConcurrentOperationsInPrimaryOwnerTest` | in | not yet | expiration, eviction and the data container |
| `core/eviction/impl/MarshalledValuesEvictionTest` | in | not yet | expiration, eviction and the data container |
| `core/eviction/impl/MarshalledValuesManualEvictionTest` | in | not yet | expiration, eviction and the data container |
| `core/eviction/impl/MemoryBasedEvictionFunctionalStoreAsBinaryTest` | out | - | eviction by memory size or by exception; only the max-count bound with removal is ported |
| `core/eviction/impl/MemoryBasedEvictionFunctionalTest` | out | - | eviction by memory size or by exception; only the max-count bound with removal is ported |
| `core/eviction/impl/MemoryEvictionTest` | in | not yet | expiration, eviction and the data container |
| `core/executors/BlockingTaskAwareExecutorServiceTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/executors/ExecutorAllCompletionServiceTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/executors/LimitedExecutorTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/executors/SemaphoreCompletionServiceTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/expiration/impl/ClusterExpirationLifespanLoaderTest` | out | - | persistence stores |
| `core/expiration/impl/ClusterExpirationLifespanTest` | in | not yet | expiration, eviction and the data container |
| `core/expiration/impl/ClusterExpirationMaxIdleLoaderTest` | out | - | persistence stores |
| `core/expiration/impl/ClusterExpirationMaxIdleTest` | in | not yet | expiration, eviction and the data container |
| `core/expiration/impl/CustomLoaderNonNullWithExpirationTest` | out | - | persistence stores |
| `core/expiration/impl/ExpirationFileStoreDistListenerFunctionalTest` | out | - | persistence stores |
| `core/expiration/impl/ExpirationFileStoreListenerFunctionalTest` | out | - | persistence stores |
| `core/expiration/impl/ExpirationFunctionalTest` | in | not yet | expiration, eviction and the data container |
| `core/expiration/impl/ExpirationListenerFunctionalTest` | in | not yet | expiration, eviction and the data container |
| `core/expiration/impl/ExpirationManagerTest` | in | not yet | expiration, eviction and the data container |
| `core/expiration/impl/ExpirationStoreFunctionalTest` | out | - | persistence stores |
| `core/expiration/impl/ExpirationStoreListenerFunctionalTest` | out | - | persistence stores |
| `core/expiration/impl/ExpirationThreadCountTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/expiration/impl/ExpirationWithClusteredWriteSkewTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiration/impl/ExpiredCacheListener` | out | - | shared base or helper of other classes, no test method of its own |
| `core/expiration/impl/MaxIdlePessimisticTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiry/AutoCommitExpiryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiry/DistAutoCommitExpiryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiry/DistNoAutoCommitExpiryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiry/ExpiryTest` | in | not yet | expiration, eviction and the data container |
| `core/expiry/LocalAutoCommitExpiryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiry/LocalNoAutoCommitExpiryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiry/ReplAutoCommitExpiryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiry/ReplNoAutoCommitExpiryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/expiry/ReplicatedExpiryTest` | in | not yet | expiration, eviction and the data container |
| `core/factories/ComponentRegistryTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/factories/DataContainerFactoryTest` | in | adapted | expiration, eviction and the data container |
| `core/factories/TestDelayFactory` | out | - | shared base or helper of other classes, no test method of its own |
| `core/factories/impl/BasicComponentRegistryImplTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/factories/impl/FactoryAutoInstantiationTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/factories/impl/MockBasicComponentRegistry` | out | - | shared base or helper of other classes, no test method of its own |
| `core/factories/impl/TestComponentAccessors` | out | - | shared base or helper of other classes, no test method of its own |
| `core/factories/threads/ThreadNameInfoTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/filter/CompositeKeyValueFilterConverter` | out | - | shared base or helper of other classes, no test method of its own |
| `core/functional/AbstractFunctionalOpTest` | in | no test methods | functional commands and compute |
| `core/functional/AbstractFunctionalTest` | in | no test methods | functional commands and compute |
| `core/functional/FunctionalCachestoreTest` | out | - | persistence stores |
| `core/functional/FunctionalConcurrentMapEventsTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalConcurrentMapTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalDistributionTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalEncodingTypeTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/functional/FunctionalInMemoryTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalL1Test` | out | - | L1 cache |
| `core/functional/FunctionalListenerAssertions` | out | - | shared base or helper of other classes, no test method of its own |
| `core/functional/FunctionalListenersTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalMapEventsTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalMapTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalNoopDoesNotGoToBackupTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalSimpleTutorialTest` | in | not yet | functional commands and compute |
| `core/functional/FunctionalStorageTypeTest` | out | - | off-heap storage |
| `core/functional/FunctionalTestUtils` | out | - | shared base or helper of other classes, no test method of its own |
| `core/functional/FunctionalTxInMemoryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/functional/FunctionalWriteSkewInMemoryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/functional/TestFunctionalInterfaces` | out | - | shared base or helper of other classes, no test method of its own |
| `core/functional/decorators/FunctionalAdvancedCache` | out | - | shared base or helper of other classes, no test method of its own |
| `core/functional/decorators/FunctionalConcurrentMap` | out | - | shared base or helper of other classes, no test method of its own |
| `core/functional/decorators/FunctionalListeners` | out | - | shared base or helper of other classes, no test method of its own |
| `core/functional/distribution/rehash/FunctionalNonTxBackupOwnerBecomingPrimaryOwnerTest` | in | not yet | functional commands and compute |
| `core/functional/distribution/rehash/FunctionalNonTxJoinerBecomingBackupOwnerTest` | in | not yet | functional commands and compute |
| `core/functional/distribution/rehash/FunctionalTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/functional/expiry/FunctionalExpiryTest` | in | no test methods | functional commands and compute |
| `core/functional/impl/MetaParamsTest` | in | not yet | functional commands and compute |
| `core/functional/persistence/FunctionalPersistenceTest` | out | - | persistence stores |
| `core/functional/stress/ReadOnlyKeyCommandStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/globalstate/AbstractGlobalStateRestartTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/GlobalStateBackwardsCompatibilityTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/GlobalStateRestartJoinWithZeroCapacityTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/GlobalStateRestartWithCacheTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/GlobalStateTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/NoOpGlobalConfigurationManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/globalstate/NodeRestartPartitionHandlingTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/ScopedPersistentStateTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/ThreeNodeDistGlobalStateRestartTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/ThreeNodeGlobalStatePartialRestartTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/ThreeNodeReplGlobalStateRestartTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/globalstate/ThreeNodeTopologyReinstallTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/health/impl/CacheHealthImplTest` | in | not yet | health and statistics |
| `core/health/impl/ClusterHealthImplTest` | in | not yet | health and statistics |
| `core/health/impl/HostInfoImplTest` | in | not yet | health and statistics |
| `core/interceptors/ConcurrentInterceptorVisibilityTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/interceptors/FooInterceptor` | out | - | shared base or helper of other classes, no test method of its own |
| `core/interceptors/distribution/L1WriteSynchronizerTest` | out | - | L1 cache |
| `core/interceptors/impl/AsyncInterceptorChainInvocationTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/interceptors/impl/AsyncInterceptorChainTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/interceptors/impl/CacheMgmtInterceptorTest` | in | not yet | health and statistics |
| `core/interceptors/impl/CacheWriterTxModificationsTest` | out | - | persistence stores |
| `core/interceptors/impl/QueueAsyncInvocationStageTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/invalidation/AsyncInvalidationTest` | out | - | invalidation and scattered modes |
| `core/invalidation/BaseInvalidationTest` | out | - | invalidation and scattered modes |
| `core/invalidation/ClusteredCacheLoaderInvalidationTest` | out | - | invalidation and scattered modes |
| `core/invalidation/InvalidationExceptionTest` | out | - | invalidation and scattered modes |
| `core/invalidation/InvalidationPersistenceTest` | out | - | invalidation and scattered modes |
| `core/invalidation/InvalidationPreloadTest` | out | - | invalidation and scattered modes |
| `core/invalidation/NonTxInvalidationLockingTest` | out | - | invalidation and scattered modes |
| `core/invalidation/SyncInvalidationTest` | out | - | invalidation and scattered modes |
| `core/invalidation/TxInvalidationLockingTest` | out | - | invalidation and scattered modes |
| `core/invalidation/WriteStoreInvalidationTest` | out | - | invalidation and scattered modes |
| `core/jmx/AbstractClusterMBeanTest` | out | - | JMX only |
| `core/jmx/ActivationAndPassivationInterceptorMBeanTest` | out | - | JMX only |
| `core/jmx/CacheAvailabilityJmxTest` | out | - | JMX only |
| `core/jmx/CacheConfigurationMBeanTest` | out | - | JMX only |
| `core/jmx/CacheContainerStatsMBeanTest` | out | - | JMX only |
| `core/jmx/CacheLoaderAndCacheWriterInterceptorMBeanTest` | out | - | JMX only |
| `core/jmx/CacheMBeanTest` | out | - | JMX only |
| `core/jmx/CacheManagerMBeanTest` | out | - | JMX only |
| `core/jmx/CacheMgmtInterceptorMBeanTest` | out | - | JMX only |
| `core/jmx/CacheOpsTest` | out | - | JMX only |
| `core/jmx/ClusterCacheStatsMBeanTest` | out | - | JMX only |
| `core/jmx/ClusterContainerStatsMBeanTest` | out | - | JMX only |
| `core/jmx/ClusteredCacheManagerMBeanTest` | out | - | JMX only |
| `core/jmx/ClusteredCacheMgmtInterceptorMBeanTest` | out | - | JMX only |
| `core/jmx/CustomMBeanServerPropertiesTest` | out | - | JMX only |
| `core/jmx/HealthJmxTest` | out | - | JMX only |
| `core/jmx/JmxStatsFunctionalTest` | out | - | JMX only |
| `core/jmx/MvccLockManagerMBeanTest` | out | - | JMX only |
| `core/jmx/RpcManagerMBeanTest` | out | - | JMX only |
| `core/jmx/TxInterceptorMBeanTest` | out | - | JMX only |
| `core/jmx/XSiteMBeanTest` | out | - | JMX only |
| `core/lock/APIDistTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/APITest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/CheckNoRemoteCallForLocalKeyDistTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/CheckNoRemoteCallForLocalKeyTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/CheckRemoteLockAcquiredOnlyOnceDistTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/CheckRemoteLockAcquiredOnlyOnceTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/ExplicitLockingAndOptimisticCachesTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/ExplicitUnlockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/FailInterceptor` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/InfinispanLockTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/lock/InvalidationModePessimisticLockReleaseTest` | out | - | invalidation and scattered modes |
| `core/lock/KeyLockTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/lock/L1LockTest` | out | - | L1 cache |
| `core/lock/LockContainerTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/lock/LockManagerTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/lock/NonTxRemoteLockTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/lock/OptimisticTxFailureAfterLockingTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/PessimistTxFailureAfterLockingTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/SimpleLockContainerTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/lock/StaleEagerLocksOnPrepareFailureTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/StaleLocksOnPrepareFailureTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/StaleLocksTransactionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/StripedHashFunctionTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/lock/singlelock/AbstractCrashTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/AbstractInitiatorCrashTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/AbstractLockOwnerCrashTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/AbstractNoCrashTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/MainOwnerChangesLockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/MainOwnerChangesPessimisticLockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/MinViewIdCalculusTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/NoPrepareRpcForPessimisticTransactionsTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/OriginatorBecomesOwnerLockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/SinglePhaseCommitForPessimisticCachesTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/optimistic/BasicSingleLockOptimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/optimistic/InitiatorCrashOptimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/optimistic/LockOwnerCrashOptimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/optimistic/SyncBasicSingleLockOptimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/pessimistic/BasicSingleLockPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/pessimistic/InitiatorCrashPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/pessimistic/LockOwnerCrashPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/pessimistic/SyncBasicSingleLockPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/replicated/optimistic/BasicSingleLockReplOptTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/replicated/optimistic/InitiatorCrashOptimisticReplTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/replicated/optimistic/LockOwnerCrashOptimisticReplTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/replicated/pessimistic/BasicSingleLockRepPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/replicated/pessimistic/InitiatorCrashPessimisticReplTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/lock/singlelock/replicated/pessimistic/LockOwnerCrashPessimisticReplTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/manager/AllClusterExecutorExecutionPolicyTest` | in | ported | cluster executor |
| `core/manager/AllClusterExecutorTest` | in | adapted | cluster executor |
| `core/manager/CacheDependencyTest` | in | not yet | cache manager and cache configuration |
| `core/manager/CacheManagerAdminImmutableTest` | out | - | cluster-wide cache administration at run time |
| `core/manager/CacheManagerAdminPermanentTest` | out | - | cluster-wide cache administration at run time |
| `core/manager/CacheManagerAdminSharedPermanentTest` | out | - | cluster-wide cache administration at run time |
| `core/manager/CacheManagerAdminTest` | out | - | cluster-wide cache administration at run time |
| `core/manager/CacheManagerComponentRegistryTest` | in | not yet | cache manager and cache configuration |
| `core/manager/CacheManagerTest` | in | not yet | cache manager and cache configuration |
| `core/manager/CacheManagerXmlConfigurationTest` | in | not yet | XML configuration |
| `core/manager/ConcurrentCacheManagerTest` | in | not yet | cache manager and cache configuration |
| `core/manager/DefaultCacheManagerHelper` | out | - | shared base or helper of other classes, no test method of its own |
| `core/manager/FailOverClusterExecutorTest` | in | ported | cluster executor |
| `core/manager/ImmutableCacheManagerAdminTest` | out | - | cluster-wide cache administration at run time |
| `core/manager/SingleClusterExecutorExecutionPolicyTest` | in | ported | cluster executor |
| `core/manager/SingleClusterExecutorTest` | in | no test methods | cluster executor |
| `core/manager/TestModuleRepository` | out | - | shared base or helper of other classes, no test method of its own |
| `core/manager/impl/InternalCacheManagerMock` | out | - | shared base or helper of other classes, no test method of its own |
| `core/marshall/AbstractSerializationContextInitializer` | out | - | shared base or helper of other classes, no test method of its own |
| `core/marshall/AdvancedExternalizerQuickConfigTest` | out | - | advanced externalizers, the Java-only extension point that ProtoStream schemas replace |
| `core/marshall/AdvancedExternalizerTest` | out | - | advanced externalizers, the Java-only extension point that ProtoStream schemas replace |
| `core/marshall/ConcurrentMarshallerTest` | in | adapted | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/DefensiveCopyTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/marshall/DuplicateIdTest` | out | - | advanced externalizers, the Java-only extension point that ProtoStream schemas replace |
| `core/marshall/InvalidatedMarshalledValueTest` | out | - | invalidation and scattered modes |
| `core/marshall/MarshallExternalizersTest` | in | adapted | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/MarshalledValueSingleNodeTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/marshall/MarshalledValuesFineGrainedTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/marshall/MarshallerPickAfterCacheRestart` | in | adapted | user marshaller and schema registration |
| `core/marshall/ProtostreamUserMarshallerTest` | in | adapted | user marshaller and schema registration |
| `core/marshall/ServiceLoadSerializationContextInitializerTest` | in | adapted | user marshaller and schema registration |
| `core/marshall/StoreAsBinaryConfigTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/marshall/TestObjectStreamMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `core/marshall/VersionAwareMarshallerTest` | in | adapted | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/core/ExternalizerConfigurationValidationTest` | out | - | advanced externalizers, the Java-only extension point that ProtoStream schemas replace |
| `core/marshall/core/PrimitivesTest` | in | partial 1/2 | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/core/StoreAsBinaryTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/marshall/exts/AbstractExternalizerTest` | in | no test methods | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/exts/DoubleSummaryStatisticsExternalizerTest` | in | not yet | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/exts/IntSummaryStatisticsExternalizerTest` | in | not yet | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/exts/LongSummaryStatisticsExternalizerTest` | in | not yet | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/exts/RemoteExceptionExternalizerTest` | in | ported | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/marshall/persistence/impl/MarshalledEntryUtil` | out | - | shared base or helper of other classes, no test method of its own |
| `core/metadata/InternalMetadataTest` | in | not yet | expiration, eviction and the data container |
| `core/metrics/ClusteredCacheManagerMetricsTest` | out | - | metrics export and tracing |
| `core/metrics/impl/VendorAdditionalMetricsTest` | out | - | metrics export and tracing |
| `core/notifications/AsyncNotificationTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/CacheListenerCacheLoaderTest` | out | - | persistence stores |
| `core/notifications/CacheListenerRemovalTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/ConcurrentNotificationTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/DistListenerTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/MergeViewTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/BaseCacheNotifierImplInitialTransferTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheEventFilterConverterTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheListener` | out | - | shared base or helper of other classes, no test method of its own |
| `core/notifications/cachelistener/CacheListenerVisibilityTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheNotifierFilterTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheNotifierImplInitialTransferDistTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheNotifierImplInitialTransferInvalTest` | out | - | invalidation and scattered modes |
| `core/notifications/cachelistener/CacheNotifierImplInitialTransferLocalTest` | in | no test methods | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheNotifierImplInitialTransferReplTest` | in | no test methods | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheNotifierImplTest` | in | adapted | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheNotifierImplWithConverterTest` | in | no test methods | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheNotifierInvalidationTest` | out | - | invalidation and scattered modes |
| `core/notifications/cachelistener/CacheNotifierPersistenceFilterTest` | out | - | persistence stores |
| `core/notifications/cachelistener/CacheNotifierTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/CacheNotifierTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/DuplicatedEventsTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/FakeEncoderRegistry` | out | - | shared base or helper of other classes, no test method of its own |
| `core/notifications/cachelistener/FilterListenerTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/ListenerExceptionTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/ListenerExceptionWithSynchronizationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/ListenerRegistrationTest` | in | ported | cache and cache-manager listeners |
| `core/notifications/cachelistener/MultipleListenerConverterTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/OnlyPrimaryOwnerTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachelistener/PrimaryOwnerCacheListener` | out | - | shared base or helper of other classes, no test method of its own |
| `core/notifications/cachelistener/SimpleCacheNotifierTest` | in | no test methods | cache and cache-manager listeners |
| `core/notifications/cachelistener/SkipListenerCacheNotifierTest` | in | no test methods | cache and cache-manager listeners |
| `core/notifications/cachelistener/TransactionSuspendedCacheNotifierTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/cluster/AbstractClusterListenerDistAddListenerTest` | in | not yet | cluster listeners |
| `core/notifications/cachelistener/cluster/AbstractClusterListenerNonTxTest` | in | ported | cluster listeners |
| `core/notifications/cachelistener/cluster/AbstractClusterListenerTest` | in | adapted | cluster listeners |
| `core/notifications/cachelistener/cluster/AbstractClusterListenerTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/cluster/AbstractClusterListenerUtilTest` | in | no test methods | cluster listeners |
| `core/notifications/cachelistener/cluster/ClusterListenerDistAddListenerTest` | in | no test methods | cluster listeners |
| `core/notifications/cachelistener/cluster/ClusterListenerDistInitialStateTest` | in | no test methods | cluster listeners |
| `core/notifications/cachelistener/cluster/ClusterListenerDistTest` | in | not yet | cluster listeners |
| `core/notifications/cachelistener/cluster/ClusterListenerDistTxAddListenerTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/cluster/ClusterListenerDistTxInitialStateTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/cluster/ClusterListenerDistTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/cluster/ClusterListenerFilterWithDependenciesTest` | in | not yet | cluster listeners |
| `core/notifications/cachelistener/cluster/ClusterListenerInvalTest` | out | - | invalidation and scattered modes |
| `core/notifications/cachelistener/cluster/ClusterListenerLocalTest` | in | not yet | cluster listeners |
| `core/notifications/cachelistener/cluster/ClusterListenerReplInitialStateTest` | in | no test methods | cluster listeners |
| `core/notifications/cachelistener/cluster/ClusterListenerReplTest` | in | ported | cluster listeners |
| `core/notifications/cachelistener/cluster/ClusterListenerReplTxInitialStateTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/cluster/ClusterListenerReplTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/notifications/cachelistener/cluster/ClusterListenerStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/notifications/cachelistener/cluster/ClusteredListenerJoinsTest` | in | not yet | cluster listeners |
| `core/notifications/cachelistener/cluster/NoOpCacheEventFilterConverterWithDependencies` | out | - | shared base or helper of other classes, no test method of its own |
| `core/notifications/cachelistener/cluster/RehashClusterListenerTest` | in | not yet | cluster listeners |
| `core/notifications/cachemanagerlistener/CacheManagerListener` | out | - | shared base or helper of other classes, no test method of its own |
| `core/notifications/cachemanagerlistener/CacheManagerNotifierImplTest` | in | not yet | cache and cache-manager listeners |
| `core/notifications/cachemanagerlistener/CacheManagerNotifierTest` | in | not yet | cache and cache-manager listeners |
| `core/partitionhandling/BaseOptimisticTxPartitionAndMergeTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/BasePartitionHandlingTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/BasePessimisticTxPartitionAndMergeTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/BaseStatefulPartitionHandlingTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/BaseTxPartitionAndMergeTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/DegradedJoinTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/DelayedAvailabilityUpdateTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/ForceWriteLockDegradedPartitionTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/IndependentClustersMergeTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/LockPartitionHandlingTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/NumOwnersNodeCrashInSequenceTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/NumOwnersNodeStopInSequenceTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/OptimisticTxPartitionAndMergeDuringCommitTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/OptimisticTxPartitionAndMergeDuringPrepareTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/OptimisticTxPartitionAndMergeDuringRollbackTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/PartitionHappeningTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/PartitionStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/partitionhandling/PessimisticTxPartitionAndMergeDuringPrepareTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/PessimisticTxPartitionAndMergeDuringRollbackTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/PessimisticTxPartitionAndMergeDuringRuntimeTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/PessimisticTxPartitionHandlingReleaseLockTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/PreferConsistencyRestartTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/PreferConsistencyStrategyTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/StreamDistPartitionHandlingTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/StreamReplPartitionHandlingTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/ThreeNodesReplicatedSplitAndMergeTest` | in | adapted | cluster topology, rebalance, merge and transport |
| `core/partitionhandling/ThreeWaySplitAndMergeTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/TwoWaySplitAndMergeTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/partitionhandling/impl/PreferAvailabilityStrategyTest` | in | not yet | cluster topology, rebalance, merge and transport |
| `core/persistence/APINonTxPersistenceTest` | out | - | persistence stores |
| `core/persistence/AbstractPersistenceCompatibilityTest` | out | - | persistence stores |
| `core/persistence/ActivationDuringEvictTest` | out | - | persistence stores |
| `core/persistence/AddStoreTest` | out | - | persistence stores |
| `core/persistence/AsyncStoreParallelIterationTest` | out | - | persistence stores |
| `core/persistence/BaseNonBlockingStoreTest` | out | - | persistence stores |
| `core/persistence/BaseStoreFunctionalTest` | out | - | persistence stores |
| `core/persistence/CacheLoaderFunctionalTest` | out | - | persistence stores |
| `core/persistence/CacheLoaderRepeatableReadFunctionalTest` | out | - | persistence stores |
| `core/persistence/ClassLoaderManagerDisablingTest` | out | - | persistence stores |
| `core/persistence/ClusterCacheLoaderTest` | out | - | persistence stores |
| `core/persistence/ClusteredConditionalCommandPassivationTest` | out | - | persistence stores |
| `core/persistence/ClusteredConditionalCommandTest` | out | - | persistence stores |
| `core/persistence/ClusteredTxConditionalCommandPassivationTest` | out | - | persistence stores |
| `core/persistence/ClusteredTxConditionalCommandTest` | out | - | persistence stores |
| `core/persistence/ConcurrentLoadAndEvictTest` | out | - | persistence stores |
| `core/persistence/ConcurrentLoadAndEvictTxTest` | out | - | persistence stores |
| `core/persistence/DummyInitializationContext` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/DummyStoreParallelIterationTest` | out | - | persistence stores |
| `core/persistence/FlushingAsyncStoreTest` | out | - | persistence stores |
| `core/persistence/IdentityKeyValueWrapper` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/IgnoreModificationsStoreTest` | out | - | persistence stores |
| `core/persistence/InitCountTest` | out | - | persistence stores |
| `core/persistence/KeyValueWrapper` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/LocalConditionalCommandPassivationTest` | out | - | persistence stores |
| `core/persistence/LocalConditionalCommandTest` | out | - | persistence stores |
| `core/persistence/LocalModeNoPassivationTest` | out | - | persistence stores |
| `core/persistence/LocalModePassivationTest` | out | - | persistence stores |
| `core/persistence/LocalTxConditionalCommandPassivationTest` | out | - | persistence stores |
| `core/persistence/LocalTxConditionalCommandTest` | out | - | persistence stores |
| `core/persistence/MultiStoresFunctionalTest` | out | - | persistence stores |
| `core/persistence/ParallelIterationTest` | out | - | persistence stores |
| `core/persistence/PassivatePersistentTest` | out | - | persistence stores |
| `core/persistence/PassivationFunctionalTest` | out | - | persistence stores |
| `core/persistence/PassivationOptionsTest` | out | - | persistence stores |
| `core/persistence/PersistenceManagerAvailabilityTest` | out | - | persistence stores |
| `core/persistence/PreloadWithAsyncStoreTest` | out | - | persistence stores |
| `core/persistence/SharedStoreTest` | out | - | persistence stores |
| `core/persistence/SingleFileStoreParallelIterationTest` | out | - | persistence stores |
| `core/persistence/SoftIndexFileStoreParallelIterationTest` | out | - | persistence stores |
| `core/persistence/StoreConfigurationValidationTest` | out | - | persistence stores |
| `core/persistence/UnnecessaryLoadingTest` | out | - | persistence stores |
| `core/persistence/WriteBehindFaultToleranceTest` | out | - | persistence stores |
| `core/persistence/WriteSkewCacheLoaderFunctionalTest` | out | - | persistence stores |
| `core/persistence/dummy/Attribute` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/dummy/DummyInMemoryStore` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/dummy/DummyInMemoryStoreConfiguration` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/dummy/DummyInMemoryStoreConfigurationBuilder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/dummy/DummyInMemoryStoreConfigurationParser` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/dummy/DummyInMemoryStoreFunctionalTest` | out | - | persistence stores |
| `core/persistence/dummy/DummyInMemoryStoreTest` | out | - | persistence stores |
| `core/persistence/dummy/Element` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/file/BoundedSingleFileStoreTest` | out | - | persistence stores |
| `core/persistence/file/SingleFileGracefulShutdownMigrationTest` | out | - | persistence stores |
| `core/persistence/file/SingleFileGracefulShutdownMigrationXsiteTest` | out | - | persistence stores |
| `core/persistence/file/SingleFileMigrateCorruptTest` | out | - | persistence stores |
| `core/persistence/file/SingleFileStoreCompatibilityTest` | out | - | persistence stores |
| `core/persistence/file/SingleFileStoreFunctionalTest` | out | - | persistence stores |
| `core/persistence/file/SingleFileStoreStressTest` | out | - | persistence stores |
| `core/persistence/file/SingleFileStoreTest` | out | - | persistence stores |
| `core/persistence/keymappers/DefaultTwoWayKey2StringMapperTest` | out | - | persistence stores |
| `core/persistence/manager/PersistenceManagerTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreCompatibilityTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreCorruptRestartTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreDistFourNodeTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreFileStatsTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreFunctionalTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreLockingTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreRestartTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreSplitInnerNodeTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreStressTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreTest` | out | - | persistence stores |
| `core/persistence/sifs/SoftIndexFileStoreTestUtils` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/support/AsyncStoreEvictionTest` | out | - | persistence stores |
| `core/persistence/support/AsyncStoreTest` | out | - | persistence stores |
| `core/persistence/support/BatchAsyncStoreTest` | out | - | persistence stores |
| `core/persistence/support/DelayStore` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/support/EnsureNonBlockingStore` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/support/FailStore` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/support/ReplAsyncStoreTest` | out | - | persistence stores |
| `core/persistence/support/WaitDelegatingNonBlockingStore` | out | - | shared base or helper of other classes, no test method of its own |
| `core/persistence/support/WaitNonBlockingStore` | out | - | shared base or helper of other classes, no test method of its own |
| `core/profiling/AbstractProfileTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/profiling/CacheCreationStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/profiling/MemConsumptionTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/profiling/ProfileTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/profiling/TestProfileSlave` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/profiling/testinternals/Generator` | out | - | shared base or helper of other classes, no test method of its own |
| `core/profiling/testinternals/TaskRunner` | out | - | shared base or helper of other classes, no test method of its own |
| `core/reactive/RxJavaPublisherTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/reactive/publisher/impl/PersistenceLocalPublisherManagerTest` | out | - | persistence stores |
| `core/reactive/publisher/impl/PublisherManagerGetKeyStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/reactive/publisher/impl/RehashClusterPublisherManagerTest` | in | not yet | distributed and local streams (publisher commands) |
| `core/reactive/publisher/impl/SimpleClusterPublisherManagerTest` | in | not yet | distributed and local streams (publisher commands) |
| `core/reactive/publisher/impl/SimpleLocalPublisherManagerTest` | in | not yet | distributed and local streams (publisher commands) |
| `core/remoting/AsynchronousInvocationTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/FailureType` | out | - | shared base or helper of other classes, no test method of its own |
| `core/remoting/MessageSentToLeaverTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/NonExistentCacheTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/RaftTest` | out | - | the FORK protocol: the port is given a plain channel |
| `core/remoting/RemoteExceptionHandlingWithStateTransferTest` | in | no test methods | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/RemoteShutdownDuringOperationTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/TransportSenderExceptionHandlingTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/inboundhandler/BlockingInboundInvocationHandler` | out | - | shared base or helper of other classes, no test method of its own |
| `core/remoting/inboundhandler/OffloadInboundInvocationHandler` | out | - | shared base or helper of other classes, no test method of its own |
| `core/remoting/jgroups/ChannelLookupTest` | in | not yet | cache manager and cache configuration |
| `core/remoting/jgroups/MissingUpHandlerTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/jgroups/NonExistingJGroupsConfigTest` | in | not yet | XML configuration |
| `core/remoting/rpc/CustomCacheRpcCommand` | out | - | the Java module and custom command extension points |
| `core/remoting/rpc/CustomReplicableCommand` | out | - | the Java module and custom command extension points |
| `core/remoting/rpc/RpcManagerCustomCacheRpcCommandTest` | out | - | the Java module and custom command extension points |
| `core/remoting/rpc/RpcManagerCustomReplicableCommandTest` | out | - | the Java module and custom command extension points |
| `core/remoting/rpc/RpcManagerTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/rpc/RpcManagerTimeoutTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/remoting/rpc/SleepingCacheRpcCommand` | out | - | shared base or helper of other classes, no test method of its own |
| `core/remoting/transport/InitialClusterSizeTest` | in | not yet | cache manager and cache configuration |
| `core/remoting/transport/MockTransport` | out | - | shared base or helper of other classes, no test method of its own |
| `core/remoting/transport/jgroups/JGroupsBackupResponseUnitTest` | out | - | cross-site replication |
| `core/remoting/transport/jgroups/JGroupsTransportTest` | in | not yet | cluster topology, rebalance, merge and transport |
| `core/replication/AsyncAPITxSyncReplTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/replication/FlagsReplicationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/replication/ForceSyncAsyncFlagsTest` | in | not yet | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/replication/ReplicatedAPITest` | in | adapted | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/replication/ReplicationExceptionTest` | in | partial 2/3 | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/replication/SyncCacheListenerTest` | in | adapted | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/replication/SyncLockingTest` | in | adapted | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/replication/SyncPessimisticLockingTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/replication/SyncReplTest` | in | adapted | replicated (REPL_SYNC) write path, locking and remote commands |
| `core/security/BaseAuthorizationTest` | out | - | cache authorization |
| `core/security/CacheAuthorizationTest` | out | - | cache authorization |
| `core/security/CacheImplicitRolesAuthorizationTest` | out | - | cache authorization |
| `core/security/CacheManagerAuthorizationTest` | out | - | cache authorization |
| `core/security/ClusteredSecureCacheTest` | out | - | cache authorization |
| `core/security/CustomAuditLoggerTest` | out | - | cache authorization |
| `core/security/DynamicRBACRestartTest` | out | - | cache authorization |
| `core/security/DynamicRBACTest` | out | - | cache authorization |
| `core/security/RoleMapperTest` | out | - | cache authorization |
| `core/security/RolePermissionNoACLCacheTest` | out | - | cache authorization |
| `core/security/RolePermissionTest` | out | - | cache authorization |
| `core/security/SecureCacheTestDriver` | out | - | shared base or helper of other classes, no test method of its own |
| `core/security/SecureListenerTest` | out | - | cache authorization |
| `core/security/SecurityConfigurationTest` | out | - | cache authorization |
| `core/security/SecurityXmlFileParsingTest` | out | - | cache authorization |
| `core/security/TestCachePermission` | out | - | shared base or helper of other classes, no test method of its own |
| `core/statetransfer/ClusterTopologyManagerTest` | in | adapted | state transfer |
| `core/statetransfer/CommitManagerTest` | in | ported | state transfer |
| `core/statetransfer/CommitTimeoutTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/ConcurrentStartChanelLookupTest` | in | not yet | state transfer |
| `core/statetransfer/ConcurrentStartForkChannelTest` | out | - | the FORK protocol: the port is given a plain channel |
| `core/statetransfer/ConcurrentStartTest` | in | not yet | state transfer |
| `core/statetransfer/CustomChannelLookup` | out | - | shared base or helper of other classes, no test method of its own |
| `core/statetransfer/DataRehashedEventTest` | in | not yet | cache and cache-manager listeners |
| `core/statetransfer/DelegatingStateConsumer` | out | - | shared base or helper of other classes, no test method of its own |
| `core/statetransfer/DelegatingStateTransferLock` | out | - | shared base or helper of other classes, no test method of its own |
| `core/statetransfer/DistStateTransferOnJoinConsistencyTest` | in | not yet | state transfer |
| `core/statetransfer/DistStateTransferOnLeaveConsistencyTest` | in | not yet | state transfer |
| `core/statetransfer/ForkChannelRestartTest` | out | - | the FORK protocol: the port is given a plain channel |
| `core/statetransfer/GetWithForceWriteLockRetryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/InitialStateTransferCompletionTest` | in | not yet | state transfer |
| `core/statetransfer/JoinInNewThreadTest` | in | not yet | state transfer |
| `core/statetransfer/LeaveDuringStateTransferTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/statetransfer/ManyTxsDuringStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/MergeDuringReplaceTest` | in | adapted | state transfer |
| `core/statetransfer/NonTxStateTransferInvalidationTest` | out | - | invalidation and scattered modes |
| `core/statetransfer/OperationsDuringStateTransferTest` | in | adapted | state transfer |
| `core/statetransfer/OrphanTransactionsCleanupTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/OutboundTransferTaskTest` | in | not yet | state transfer |
| `core/statetransfer/PerCacheRebalancePolicyJmxTest` | out | - | JMX only |
| `core/statetransfer/PrepareTimeoutTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/PutAllDuringJoinTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/statetransfer/ReadAfterLosingOwnershipTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/statetransfer/ReadAfterLostDataTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/statetransfer/RebalancePolicyJmxTest` | out | - | JMX only |
| `core/statetransfer/RemoteGetDuringStateTransferTest` | in | not yet | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/statetransfer/ReplCommandForwardingTest` | in | not yet | state transfer |
| `core/statetransfer/ReplCommandRetryTest` | in | ported | state transfer |
| `core/statetransfer/ReplStateTransferCacheLoaderTest` | out | - | persistence stores |
| `core/statetransfer/ReplStateTransferOnJoinConsistencyTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/StaleLocksWithCommitDuringStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/StaleLocksWithLockOnlyTxDuringStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/StaleTxWithCommitDuringStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/StateConsumerTest` | in | adapted | state transfer |
| `core/statetransfer/StateProviderTest` | in | adapted | state transfer |
| `core/statetransfer/StateTransferCacheLoaderFunctionalTest` | out | - | persistence stores |
| `core/statetransfer/StateTransferDistSharedCacheLoaderFunctionalTest` | out | - | persistence stores |
| `core/statetransfer/StateTransferExpiredStoreTest` | out | - | persistence stores |
| `core/statetransfer/StateTransferFunctionalTest` | in | adapted | state transfer |
| `core/statetransfer/StateTransferLargeObjectTest` | in | adapted | distributed (DIST_SYNC) reads, writes and rebalance |
| `core/statetransfer/StateTransferPessimisticTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/StateTransferRestart2Test` | in | not yet | state transfer |
| `core/statetransfer/StateTransferRestartTest` | in | not yet | state transfer |
| `core/statetransfer/StateTransferSegmentMetricsTest` | in | not yet | health and statistics |
| `core/statetransfer/StateTransferTestingUtil` | out | - | shared base or helper of other classes, no test method of its own |
| `core/statetransfer/StateTransferTimestampsTest` | in | not yet | state transfer |
| `core/statetransfer/StatefulSetRollingUpgradeTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/statetransfer/TestKey` | out | - | shared base or helper of other classes, no test method of its own |
| `core/statetransfer/TxDuringStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/TxReplay2Test` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/TxReplay3Test` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/TxReplayTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/statetransfer/WriteSkewDuringStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/stats/ClusteredStatsTest` | in | not yet | health and statistics |
| `core/stats/SingleStatsTest` | in | not yet | health and statistics |
| `core/stats/StatsMinNodeTest` | in | not yet | health and statistics |
| `core/stream/BaseClusteredStreamIteratorTest` | in | adapted | distributed and local streams (publisher commands) |
| `core/stream/BaseSetupStreamIteratorTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/BaseStreamIteratorEvictionTest` | in | not yet | distributed and local streams (publisher commands) |
| `core/stream/BaseStreamIteratorTest` | in | partial 2/12 | distributed and local streams (publisher commands) |
| `core/stream/BaseStreamIteratorWithLoaderTest` | out | - | persistence stores |
| `core/stream/BaseStreamTest` | in | partial 5/123 | distributed and local streams (publisher commands) |
| `core/stream/DenyReadWritesStreamTest` | out | - | partition handling and conflict resolution: only the default availability on merge is ported |
| `core/stream/DistributedIteratorEvictionTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/DistributedNonRehashStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/DistributedParallelNonRehashStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/DistributedParallelStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/DistributedSequentialNonRehashStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/DistributedSequentialStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/DistributedStreamIteratorExceptionTest` | in | not yet | distributed and local streams (publisher commands) |
| `core/stream/DistributedStreamIteratorReadCommittedTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/stream/DistributedStreamIteratorRepeatableReadTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/stream/DistributedStreamIteratorTest` | in | partial 4/11 | distributed and local streams (publisher commands) |
| `core/stream/DistributedStreamIteratorWithLoaderTest` | out | - | persistence stores |
| `core/stream/DistributedStreamIteratorWithPassivationTest` | out | - | persistence stores |
| `core/stream/DistributedStreamIteratorWithStoreAsBinaryTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/stream/DistributedStreamOffHeapTest` | out | - | off-heap storage |
| `core/stream/DistributedStreamRehashTest` | in | not yet | distributed and local streams (publisher commands) |
| `core/stream/DistributedStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/DistributedWriteBehindStreamIteratorTest` | out | - | persistence stores |
| `core/stream/InvalidationStreamIteratorTest` | out | - | invalidation and scattered modes |
| `core/stream/InvalidationStreamIteratorWithLoaderTest` | out | - | invalidation and scattered modes |
| `core/stream/LocalParallelStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/LocalStreamIteratorEvictionTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/LocalStreamIteratorExceptionTest` | in | not yet | distributed and local streams (publisher commands) |
| `core/stream/LocalStreamIteratorTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/LocalStreamIteratorWithLoaderTest` | out | - | persistence stores |
| `core/stream/LocalStreamIteratorWithPassivationTest` | out | - | persistence stores |
| `core/stream/LocalStreamOffHeapTest` | out | - | off-heap storage |
| `core/stream/LocalStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/LocalTxStreamTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/stream/NoOpFilterConverterWithDependencies` | out | - | shared base or helper of other classes, no test method of its own |
| `core/stream/ReplicatedStreamIteratorEvictionTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/ReplicatedStreamIteratorTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/ReplicatedStreamIteratorWithLoaderTest` | out | - | persistence stores |
| `core/stream/SimpleParallelStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/SimpleStreamOffHeapTest` | out | - | off-heap storage |
| `core/stream/SimpleStreamTest` | in | no test methods | distributed and local streams (publisher commands) |
| `core/stream/stress/DistributedStreamRehashStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/AbstractWriteSkewStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/AsyncStoreStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/DataContainerStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/DistL1WriteSkewStressTest` | out | - | L1 cache |
| `core/stress/DistWriteSkewStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/LargeCluster2StressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/LargeClusterStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/MapStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/MemoryCleanupTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/PutIfAbsentStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/ReplGetStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/stress/ReplWriteSkewStressTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `core/test/AbstractCacheTest` | out | - | tests upstream's own test framework |
| `core/test/AbstractInfinispanTest` | out | - | tests upstream's own test framework |
| `core/test/CacheManagerCallable` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/CherryPickClassLoader` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/FeaturesListener` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/Mocks` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/MultiCacheManagerCallable` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/MultipleCacheManagersTest` | out | - | tests upstream's own test framework |
| `core/test/PerCacheExecutorThread` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/ReplListener` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/RunningComponentRef` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/SingleCacheManagerTest` | out | - | tests upstream's own test framework |
| `core/test/TestBlocking` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/TestDataSCI` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/TestException` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/TestingUtil` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/TopologyChangeListener` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/ValueFuture` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/ViewChangeListener` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/arquillian/DatagridManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/CacheComponentSequencerAction` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/CommandMatcher` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/CommandMatcherBuilder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/DefaultCommandMatcher` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/DefaultInvocationMatcher` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/GlobalComponentSequencerAction` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/InboundRpcSequencerAction` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/InterceptorSequencerAction` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/InvocationMatcher` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/InvocationMatcherBuilder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/MatchCountMatcher` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/OutboundRpcSequencerAction` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/StateInvocationMatcher` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/StateSequencer` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/concurrent/StateSequencerTest` | out | - | tests upstream's own test framework |
| `core/test/concurrent/StateSequencerUtil` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/Address` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/BrokenMarshallingPojo` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/CountMarshallingPojo` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/DelayedMarshallingPojo` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/Key` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/Numerics` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/Person` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/Sex` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/data/Value` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/dataconversion/AbstractTranscoderTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `core/test/fwk/CacheEntryDelegator` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/ChainMethodInterceptor` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/CheckPoint` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/CleanupAfterMethod` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/CleanupAfterTest` | out | - | tests upstream's own test framework |
| `core/test/fwk/ClusteringDependentLogicDelegator` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/FailAllSetupTestNGHook` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/FailAllTestNGHook` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/FakeTestClass` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/InCacheMode` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/InTransactionMode` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/JGroupsConfigBuilder` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/MarshallingExceptionGenerator` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/NamedTestMethod` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/SuiteResourcesAndLogTest` | out | - | tests upstream's own test framework |
| `core/test/fwk/TEST_RELAY2` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/TcpMPingEnvironmentTest` | out | - | tests upstream's own test framework |
| `core/test/fwk/TestCacheManagerFactory` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/TestClassLocal` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/TestFrameworkFailure` | out | - | tests upstream's own test framework |
| `core/test/fwk/TestInternalCacheEntryFactory` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/TestSelector` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/TransactionSetup` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/fwk/TransportFlags` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/jndi/DummyContext` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/jndi/DummyContextFactory` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/op/TestFunctionalWriteOperation` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/op/TestOperation` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/op/TestWriteOperation` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/transport/DelayedViewJGroupsTransport` | out | - | shared base or helper of other classes, no test method of its own |
| `core/test/tx/TestLookup` | out | - | shared base or helper of other classes, no test method of its own |
| `core/topology/AbstractStatefulCluster` | out | - | shared base or helper of other classes, no test method of its own |
| `core/topology/AsymmetricClusterTest` | in | not yet | cluster topology, rebalance, merge and transport |
| `core/topology/ClusterCacheStatusTest` | in | adapted | cluster topology, rebalance, merge and transport |
| `core/topology/ClusterTopologyManagerImplTest` | in | adapted | cluster topology, rebalance, merge and transport |
| `core/topology/ClusterTopologyStatefulTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/topology/ClusterTopologyViewChangesTest` | in | not yet | cluster topology, rebalance, merge and transport |
| `core/topology/MockLocalTopologyManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/topology/StatefulShutdownDuringJoinTest` | out | - | persistent global state (a state directory kept across restarts) |
| `core/topology/TestClusterCacheStatus` | out | - | shared base or helper of other classes, no test method of its own |
| `core/topology/TopologyUnorderedJoinTest` | in | adapted | cluster topology, rebalance, merge and transport |
| `core/tx/BatchingAndEnlistmentTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ContextAffectsTransactionReadCommittedTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ContextAffectsTransactionRepeatableReadTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/DefaultEnlistmentModeTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/DummyTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/EmbeddedTransactionManagerRollbackTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/EmbeddedTransactionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/EntryWrappingInterceptorDoesNotBlockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ExceptionDuringGetTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ExplicitLockingMultipleKeyTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/FailureDuringPrepareTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/FailureWith1PCTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/GetEntryTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/InfinispanNodeFailureTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/LargeTransactionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/LocalModeTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/LockAfterNodesLeftTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/LockCleanupStateTransferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/LockReleaseWithNoWriteTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/MarkAsRollbackTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ModificationListUnitTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/NoAutoCommitAndPferTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/NoLockLostOnLongTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/NoRecoveryManagerByDefaultTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/NoRpcOnReadonlyTransactionsTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/NonTxCacheInterceptorTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/OnePhaseXATest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/OptimisticPartialCommitTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/OptimisticReadOnlyTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ParticipantFailsAfterPrepareTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/PessimisticDeadlockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/PrepareProcessedAfterOriginatorCrashTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ReadOnlyRepeatableReadTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ReadOnlyTxCleanupTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/ReadOnlyTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/RemoteLockCleanupStressTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/RemoteLockCleanupTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/RemoteTxNotCreatedOnGetTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/RollbackBeforePrepareTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/SimpleLockTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/StaleLockAfterTxAbortTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/StaleLockRecoveryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/StateTransferTransactionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TerminatedCacheWhileInTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TransactionCleanupTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TransactionCleanupWithRecoveryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TransactionManagerLookupTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TransactionXaAdapterTmIntegrationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TransactionsSpanningCachesTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TransactionsSpanningDistributedCachesTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TransactionsSpanningReplicatedCachesTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TxCleanupServiceTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TxCompletionForRolledBackTxOptTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TxCompletionForRolledBackTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TxCompletionForRolledBackXaTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/TxListenerInvocationSequenceTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/Use1PcForInducedTransactionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/Use1PcForInducedTxLockingTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/exception/ExceptionInCommandTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/exception/ReplicationTxExceptionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/exception/TxAndRemoteTimeoutExceptionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/exception/TxAndTimeoutExceptionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/AbstractClusteredTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/AbstractLocalTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/LocalOptimisticTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/LocalPessimisticTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/OptimisticDistTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/OptimisticReplTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/PessimisticDistTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/PessimisticReplTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/PrimaryOwnerChangePessimistTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/RollbackDuringLockAcquisitionTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/SizeDistTxReadCommittedTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/locking/SizeDistTxRepeatableReadTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/InDoubtXidReturnedOnceTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/LocalRecoveryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/PostCommitRecoveryStateTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/RecoveryConfigTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/RecoveryHandlerTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/RecoveryTestUtil` | out | - | shared base or helper of other classes, no test method of its own |
| `core/tx/recovery/RecoveryWithCustomCacheDistTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/RecoveryWithDefaultCacheDistTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/RecoveryWithDefaultCacheReplTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/AbstractRecoveryTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/CommitFailsReplicatedTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/CommitFailsTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/ForgetReplicationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/ForgetTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/InDoubtWithCommitFailsTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/OriginatorAndOwnerFailureReplicationTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/OriginatorAndOwnerFailureTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/recovery/admin/SimpleCacheRecoveryAdminTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/synchronisation/APIDistWithSyncTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/synchronisation/LocalModeWithSyncTxTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/synchronisation/NoXaConfigTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/tx/synchronisation/TransactionsSpanningCachesSyncTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `core/util/AbstractControlledLocalTopologyManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/AbstractDelegatingRpcManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/ActionSequencerUnitTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/BaseControlledConsistentHashFactory` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/BlockingLocalTopologyManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/ByteStringTest` | in | adapted | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `core/util/ClassFinderTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/ControlledConsistentHashFactory` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/ControlledRpcManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/ControlledTransport` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/CoreTestBlockHoundIntegration` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/CountingRequestRepository` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/CountingRpcManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/DependencyGraphTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/EmbeddedTimeServiceTest` | in | not yet | expiration, eviction and the data container |
| `core/util/EventLogSerializerTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/ExponentialBackOffImplUnitTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/FeaturesListenerTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/HashFunctionTest` | in | not yet | consistent hashing, partitioning, key groups and topology awareness |
| `core/util/InfinispanCollectionsTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/NotifierLatch` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/PersistenceMockUtil` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/ReplicatedControlledConsistentHashFactory` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/TestOperation` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/ThreadLocalLeakTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/TransactionTrackInterceptor` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/UtilTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/concurrent/BlockingManagerTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/concurrent/BlockingManagerTestUtil` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/concurrent/ConditionFutureTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `core/util/logging/events/BasicEventLoggerTest` | out | - | the event log and logging set-up |
| `core/util/logging/events/TestingEventLogManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/mocks/ControlledCommandFactory` | out | - | shared base or helper of other classes, no test method of its own |
| `core/util/tx/lookup/GeronimoTransactionManagerLookup` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/AbstractMultipleSitesTest` | out | - | cross-site replication |
| `core/xsite/AbstractTwoSitesTest` | out | - | cross-site replication |
| `core/xsite/AbstractXSiteTest` | out | - | cross-site replication |
| `core/xsite/AsyncBackupExpirationTest` | out | - | cross-site replication |
| `core/xsite/AsyncBackupTest` | out | - | cross-site replication |
| `core/xsite/BackupCacheStoppedTest` | out | - | cross-site replication |
| `core/xsite/BackupForConfigTest` | out | - | cross-site replication |
| `core/xsite/BackupForNotSpecifiedTest` | out | - | cross-site replication |
| `core/xsite/BackupReceiverDelegator` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/BackupWithSecurityTest` | out | - | cross-site replication |
| `core/xsite/BaseSiteUnreachableTest` | out | - | cross-site replication |
| `core/xsite/CacheOperationsTest` | out | - | cross-site replication |
| `core/xsite/CountingCustomFailurePolicy` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/CustomXSiteEntryMergePolicy` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/GlobalXSiteAdminOpsTest` | out | - | cross-site replication |
| `core/xsite/ImplicitBackupCacheStoppedTest` | out | - | cross-site replication |
| `core/xsite/NoFailureAsyncReplWarnFailurePolicyTest` | out | - | cross-site replication |
| `core/xsite/OperatorXmlFileParsingTest` | out | - | cross-site replication |
| `core/xsite/PreloadWithXSiteTest` | out | - | cross-site replication |
| `core/xsite/RollbackNoPreparePessimisticTest` | out | - | cross-site replication |
| `core/xsite/XSiteAdminOperationsTest` | out | - | cross-site replication |
| `core/xsite/XSiteCacheConfigurationTest` | out | - | cross-site replication |
| `core/xsite/XSiteMergePolicyUnitTest` | out | - | cross-site replication |
| `core/xsite/backupfailure/BaseBackupFailureTest` | out | - | cross-site replication |
| `core/xsite/backupfailure/CustomFailurePolicyTest` | out | - | cross-site replication |
| `core/xsite/backupfailure/NonTxBackupFailureTest` | out | - | cross-site replication |
| `core/xsite/backupfailure/OptDistBackupFailure2Test` | out | - | cross-site replication |
| `core/xsite/backupfailure/OptDistBackupFailureTest` | out | - | cross-site replication |
| `core/xsite/backupfailure/OptReplBackupFailure2Test` | out | - | cross-site replication |
| `core/xsite/backupfailure/OptReplBackupFailureTest` | out | - | cross-site replication |
| `core/xsite/backupfailure/tx/BackupCustomFailurePolicyTxFailureTest` | out | - | cross-site replication |
| `core/xsite/backupfailure/tx/BackupTxFailureTest` | out | - | cross-site replication |
| `core/xsite/irac/ControlledExponentialBackOff` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/irac/ControlledIracManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/irac/ControlledIracVersionGenerator` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/irac/ControlledTransport` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/irac/Irac3SitesConflictTest` | out | - | cross-site replication |
| `core/xsite/irac/Irac3SitesExponentialBackOffTest` | out | - | cross-site replication |
| `core/xsite/irac/IracAlwaysRemoveConflictTest` | out | - | cross-site replication |
| `core/xsite/irac/IracCustomConflictTest` | out | - | cross-site replication |
| `core/xsite/irac/IracExponentialBackOffTest` | out | - | cross-site replication |
| `core/xsite/irac/IracMaxIdleTest` | out | - | cross-site replication |
| `core/xsite/irac/IracOwnershipChangeTest` | out | - | cross-site replication |
| `core/xsite/irac/IracRestartWithGlobalStateTest` | out | - | cross-site replication |
| `core/xsite/irac/IracRestartWithoutGlobalStateTest` | out | - | cross-site replication |
| `core/xsite/irac/IracTombstoneCleanupTest` | out | - | cross-site replication |
| `core/xsite/irac/IracTombstoneUnitTest` | out | - | cross-site replication |
| `core/xsite/irac/IracVersionUnitTest` | out | - | cross-site replication |
| `core/xsite/irac/IracWriteSkewTest` | out | - | cross-site replication |
| `core/xsite/irac/ManualIracManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/irac/persistence/BaseIracPersistenceTest` | out | - | cross-site replication |
| `core/xsite/irac/persistence/IracAsyncStoreTest` | out | - | cross-site replication |
| `core/xsite/irac/persistence/IracMetadataStoreTest` | out | - | cross-site replication |
| `core/xsite/irac/persistence/IracSingleFileStoreTest` | out | - | cross-site replication |
| `core/xsite/irac/statetransfer/IracLocalStateTransferTest` | out | - | cross-site replication |
| `core/xsite/irac/statetransfer/IracStateTransferTest` | out | - | cross-site replication |
| `core/xsite/offline/AsyncOfflineTest` | out | - | cross-site replication |
| `core/xsite/offline/AsyncTimeBasedOfflineTest` | out | - | cross-site replication |
| `core/xsite/offline/ClusteredOfflineStatusTest` | out | - | cross-site replication |
| `core/xsite/offline/DelegatingTransport` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/offline/InvalidConfigurationOfflineTest` | out | - | cross-site replication |
| `core/xsite/offline/NonTxOfflineTest` | out | - | cross-site replication |
| `core/xsite/offline/OfflineStatusTest` | out | - | cross-site replication |
| `core/xsite/offline/ResetOfflineStatusTest` | out | - | cross-site replication |
| `core/xsite/offline/TxOfflineTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/AbstractDelegatingXSiteStateTransferManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/statetransfer/AbstractStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/BackupForStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/BaseStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/ControlledXSiteStateTransferManager` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/statetransfer/DistSyncNonTxStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/DistSyncOnePhaseTxStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/DistSyncOnePhaseWriteSkewTxStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/DistSyncTwoPhasesTxStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/DistSyncTwoPhasesWriteSkewTxStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/XSiteAutoStateTransferTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/XSiteProviderDelegator` | out | - | shared base or helper of other classes, no test method of its own |
| `core/xsite/statetransfer/failures/AbstractTopologyChangeTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/failures/RetryMechanismTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/failures/SiteConsumerTopologyChangeTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/failures/SiteProviderTopologyChangeTest` | out | - | cross-site replication |
| `core/xsite/statetransfer/failures/StateTransferLinkFailuresTest` | out | - | cross-site replication |

## commons

| Class | Scope | State | Reason |
|---|---|---|---|
| `commons/configuration/attributes/AttributeTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/configuration/io/NamingStrategyTest` | in | not yet | XML configuration |
| `commons/configuration/io/json/JsonConfigurationReaderTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `commons/configuration/io/json/JsonConfigurationWriterTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `commons/configuration/io/xml/XmlConfigurationReaderTest` | in | not yet | XML configuration |
| `commons/configuration/io/xml/XmlConfigurationWriterTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `commons/configuration/io/yaml/YamlConfigurationReaderTest` | out | - | configuration serialisation, older schemas and the JSON and YAML formats |
| `commons/dataconversion/BinaryTranscoderTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `commons/dataconversion/DefaultTranscoderTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `commons/dataconversion/MediaTypeResolverTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `commons/dataconversion/MediaTypeTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `commons/dataconversion/StandardConversionsTest` | out | - | transcoding between media types and binary storage: the port stores objects as they are |
| `commons/hash/MurmurHash3Old` | out | - | shared base or helper of other classes, no test method of its own |
| `commons/hash/MurmurHash3StringCompatTest` | in | ported | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `commons/io/FileWatcherTest` | in | not yet | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `commons/io/SignedNumericTest` | in | not yet | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `commons/jmx/TestMBeanServerLookup` | out | - | shared base or helper of other classes, no test method of its own |
| `commons/logging/log4j/XmlConfigurationTest` | out | - | the event log and logging set-up |
| `commons/marshall/JavaSerializationMarshallerTest` | in | adapted | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `commons/marshall/ProtoStreamMarshallerTest` | in | adapted | user marshaller and schema registration |
| `commons/marshall/ProtoStreamTypeIdsUniquenessTest` | in | not yet | ProtoStream codec |
| `commons/stat/DefaultSimpleStatTest` | in | not yet | health and statistics |
| `commons/time/ControlledTimeService` | out | - | shared base or helper of other classes, no test method of its own |
| `commons/tx/XidUnitTest` | out | - | needs transactions (batching, explicit locks and write skew checks included) |
| `commons/util/ByteQuantityParserTest` | in | not yet | XML configuration |
| `commons/util/EmptyIntSetTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/FeaturesTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/FileSystemLockTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/GlobMatcherTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/HashMapTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/MarshallUtilTest` | in | partial 6/8 | wire marshalling (GlobalMarshaller, externalizers, encodings) |
| `commons/util/MutableIntSetTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/MyBrokenSampleSPI` | out | - | shared base or helper of other classes, no test method of its own |
| `commons/util/MySampleSPI` | out | - | shared base or helper of other classes, no test method of its own |
| `commons/util/OffsetSetTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/ProgressTrackerTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/RangeSetTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/SampleSPI` | out | - | shared base or helper of other classes, no test method of its own |
| `commons/util/ServiceFinderTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/SingletonIntSetTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/SslContextFactoryTest` | out | - | TLS set-up, which belongs to the transport library |
| `commons/util/StringPropertyReplacerTest` | in | not yet | XML configuration |
| `commons/util/TimedThreadDumpTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `commons/util/TypedPropertiesTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |

## protostream/core

| Class | Scope | State | Reason |
|---|---|---|---|
| `protostream/core/MarshallingTest` | in | adapted | ProtoStream codec |
| `protostream/core/ProtoLockTest` | out | - | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `protostream/core/ProtobufParserTest` | out | - | testTagHandler walks a message by its descriptor with ProtobufParser: the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `protostream/core/ProtobufUtilTest` | in | adapted | ProtoStream codec |
| `protostream/core/SchemaEvolutionTest` | out | - | testSchemaEvolution compares two parsed .proto files: the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `protostream/core/WrappingTest` | in | adapted | ProtoStream codec |
| `protostream/core/annotations/impl/ReservedProcessorTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |
| `protostream/core/annotations/impl/testdomain/AddressAdapter` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/NonProtobufEnum` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/Simple` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestArraysAndCollectionsClass` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestArraysAndCollectionsClass2` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestBaseClass` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestBaseInterface` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestBaseInterface2` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestBaseInterface3` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestClass` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestClass3` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/TestEnum` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/UUIDAdapter` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/testdomain/subpackage/TestClass2` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/annotations/impl/types/DocumentationExtractorTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |
| `protostream/core/annotations/impl/types/ReflectionTypeFactoryTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |
| `protostream/core/config/AnnotationConfigurationTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |
| `protostream/core/domain/Account` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/Address` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/Item` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/Note` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/Numerics` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/Pair` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/PairAdapter` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/Transaction` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/User` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/AccountMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/AddressMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/CurrencyMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/GenderMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/LimitsMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/MarshallerRegistration` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/NoteMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/NumericsMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/TransactionMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/marshallers/UserMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/schema/ItemMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/domain/schema/ItemSchemaImpl` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/impl/ElementContainerTest` | in | no test methods | ProtoStream codec |
| `protostream/core/impl/FullBufferReadTest` | in | adapted | ProtoStream codec |
| `protostream/core/impl/GenericObjectTest` | in | adapted | ProtoStream codec |
| `protostream/core/impl/SerializationContextImplTest` | in | adapted | ProtoStream codec |
| `protostream/core/impl/SparseBitSetTest` | out | - | Java internals the port does not reproduce (component registry, executors, interceptor chain, utility classes) |
| `protostream/core/impl/TagWriterImplTest` | in | adapted | ProtoStream codec |
| `protostream/core/impl/TopLevelArrayTest` | in | adapted | ProtoStream codec |
| `protostream/core/impl/UnknownFieldSetImplTest` | in | adapted | ProtoStream codec |
| `protostream/core/impl/parser/AnnotationParserTest` | out | - | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `protostream/core/impl/parser/DescriptorsTest` | out | - | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `protostream/core/impl/parser/ParserTest` | out | - | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `protostream/core/impl/parser/TreePrinter` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/schema/ProtoBufSchemaTest` | out | - | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `protostream/core/test/AbstractProtoStreamTest` | in | no test methods | ProtoStream codec |
| `protostream/core/test/ExpectedLogMessage` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/core/test/PerformanceTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |

## protostream/types

| Class | Scope | State | Reason |
|---|---|---|---|
| `protostream/types/types/java/Book` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/types/types/java/BookSchema` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/types/types/java/TypesMarshallingTest` | in | adapted | ProtoStream codec |

## protostream/integrationtests

| Class | Scope | State | Reason |
|---|---|---|---|
| `protostream/integrationtests/integrationtests/compliance/ComplianceTest` | in | adapted | ProtoStream codec |
| `protostream/integrationtests/integrationtests/compliance/handwritten/CustomValue` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/compliance/handwritten/CustomValueMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/compliance/handwritten/MapsTest` | in | no test methods | ProtoStream codec |
| `protostream/integrationtests/integrationtests/compliance/handwritten/MapsTestMarshaller` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/performance/AnnotationsPerformanceTest` | out | - | stress, profiling or manual run that upstream leaves out of its default suite |
| `protostream/integrationtests/integrationtests/processor/AnnotationProcessorCompilationTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |
| `protostream/integrationtests/integrationtests/processor/UserSerializationContextInitializer` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/annotated_package/AnnotationOnPackageIntegrationTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |
| `protostream/integrationtests/integrationtests/processor/annotated_package/TestMessage` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/annotated_package/UsesTheGeneratedPackageInitializer` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/annotated_package/package-info` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/GeneratedMarshallerTest` | in | adapted | ProtoStream codec |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/FootballSchema` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/FootballTeam` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/MapOfLong` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/MapOfMapOfUUID` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/MapOfString` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/MapOfUUID` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/MapSchema` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/ModelWithMap` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/NullTestModel` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/Play` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/Player` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/SimpleEnum` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/SimpleRecord` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/processor/marshaller/model/UUIDAdapter` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/integrationtests/integrationtests/transcoding/JSONTranscodingTest` | out | - | JSON transcoding |

## protostream/processor

| Class | Scope | State | Reason |
|---|---|---|---|
| `protostream/processor/custom/annotations/MyCustomAnnotation` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/processor/custom/annotations/TypeId` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/processor/protostream/annotations/impl/processor/tests/ProbablyTheSimplestInitializerInTheWorld` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/processor/protostream/annotations/impl/processor/tests/ProtoSchemaTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |
| `protostream/processor/protostream/annotations/impl/processor/tests/ReusableInitializer` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/processor/protostream/annotations/impl/processor/tests/test_package/AnnotationOnPackageTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |
| `protostream/processor/protostream/annotations/impl/processor/tests/test_package/package-info` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/processor/protostream/annotations/impl/processor/tests/testdomain/SimpleClass` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/processor/protostream/annotations/impl/processor/tests/testdomain/SimpleEnum` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/processor/protostream/annotations/impl/processor/tests/testdomain/SimpleRecord` | out | - | shared base or helper of other classes, no test method of its own |
| `protostream/processor/protostream/annotations/impl/processor/types/MirrorTypeFactoryTest` | out | - | the annotation processor, a Java compile-time code generator: message codecs are written in Rust |

## Methods not owed in classes that are in scope

| Method | Reason |
|---|---|
| `DataContainerFactoryTest#testOffHeap` | off-heap storage |
| `DataContainerFactoryTest#testSegmentedOffHeap` | off-heap storage |
| `DataContainerFactoryTest#testEvictionRemoveNotSegmentedOffHeap` | off-heap storage |
| `DataContainerFactoryTest#testEvictionRemoveSegmentedOffHeap` | off-heap storage |
| `DataContainerFactoryTest#testSegmentedOffHeapAndL1` | off-heap storage and L1 |
| `DataContainerFactoryTest#testSegmentedL1` | L1 cache |
| `ReplicationExceptionTest#testNonMarshallableAsyncRepl` | asynchronous cache mode (REPL_ASYNC) |
| `ReplicationExceptionTest#testNonSerializableReplWithTx` | needs transactions |
| `SyncCacheListenerTest#testSyncTxRepl` | needs transactions |
| `SyncCacheListenerTest#testSyncTxReplMap` | needs transactions |
| `SyncLockingTest#testConcurrentTxLocking` | needs transactions |
| `ReplCommandRetryTest#testRetryAfterJoinLockControlCommand` | needs transactions |
| `ReplCommandRetryTest#testRetryAfterJoinOnePhasePrepareCommand` | needs transactions |
| `ReplCommandRetryTest#testRetryAfterJoinTwoPhasePrepareCommand` | needs transactions |
| `ReplCommandRetryTest#testRetryAfterJoinCommitCommand` | needs transactions |
| `StateTransferFunctionalTest#testSTWithThirdWritingTxCache` | needs transactions |
| `StateTransferFunctionalTest#testSTWithWritingTxThread` | needs transactions |
| `ClusterTopologyManagerTest#testLeaveDuringGetTransactions` | needs transactions |
| `VersionAwareMarshallerTest#testGlobalTransactionMarshalling` | needs transactions |
| `VersionAwareMarshallerTest#testListMarshalling` | needs transactions |
| `VersionAwareMarshallerTest#testMapMarshalling` | needs transactions |
| `VersionAwareMarshallerTest#testSetMarshalling` | a Java collection as a value: Keycloak's values are ProtoStream messages |
| `VersionAwareMarshallerTest#testConcurrentHashMap` | a Java collection as a value: Keycloak's values are ProtoStream messages |
| `VersionAwareMarshallerTest#testListArray` | a Java collection as a value: Keycloak's values are ProtoStream messages |
| `VersionAwareMarshallerTest#testSingletonListMarshalling` | needs transactions |
| `VersionAwareMarshallerTest#testFlagMarshalling` | a `Flag` as an object: commands carry flags as a long bit set |
| `VersionAwareMarshallerTest#testSingleFlagMarshalling` | a `Flag` as an object: commands carry flags as a long bit set |
| `VersionAwareMarshallerTest#testEnumSetSingleElementMarshalling` | an `EnumSet` as an object: commands carry flags as a long bit set |
| `VersionAwareMarshallerTest#testEnumSetMultiElementMarshalling` | an `EnumSet` as an object: commands carry flags as a long bit set |
| `VersionAwareMarshallerTest#testNonMarshallable` | a value that cannot be marshalled cannot be expressed: `CacheObject` is a closed type |
| `VersionAwareMarshallerTest#testNestedNonMarshallable` | a value that cannot be marshalled cannot be expressed: `CacheObject` is a closed type |
| `VersionAwareMarshallerTest#testIsMarshallableSerializableWithAnnotation` | externalizers of user Java classes |
| `VersionAwareMarshallerTest#testSerializableWithAnnotation` | externalizers of user Java classes |
| `VersionAwareMarshallerTest#testErrorUnmarshalling` | externalizers of user Java classes |
| `VersionAwareMarshallerTest#testExternalAndInternalWithOffset` | externalizers of user Java classes |
| `RehashTestBase#testTransactional` | needs transactions |
| `RehashTestBase#testTransactionalStress` | needs transactions |
| `KeyLockTest#testByteArrayStrippedLockTx` | needs transactions |
| `KeyLockTest#testByteArrayPerEntryLockTx` | needs transactions |
| `ProtobufUtilTest#testWithInvalidJson` | JSON transcoding |
| `ProtobufUtilTest#testWithInvalidMetaField` | JSON transcoding |
| `ProtobufUtilTest#testWithMismatchedFieldType` | JSON transcoding |
| `ProtobufUtilTest#testWithMismatchedArrayType` | JSON transcoding |
| `ProtobufUtilTest#testWithMismatchedMessageType` | JSON transcoding |
| `ProtobufUtilTest#testWithMismatchedArrayType2` | JSON transcoding |
| `ProtobufUtilTest#testJsonWithDifferentFieldOrder` | JSON transcoding |
| `ProtobufUtilTest#testJsonBytesWithIntArray` | JSON transcoding |
| `ProtobufUtilTest#testJsonWithNull` | JSON transcoding |
| `ProtobufUtilTest#testWithMalformedJson` | JSON transcoding |
| `ProtobufUtilTest#testWithInvalidTopLevelObject` | JSON transcoding |
| `ProtobufUtilTest#testWithMissingTypeSpecialField` | JSON transcoding |
| `ProtobufUtilTest#testWithMissingValueSpecialField` | JSON transcoding |
| `ProtobufUtilTest#testWithInvalidField` | JSON transcoding |
| `ProtobufUtilTest#testWithInvalidEnumField` | JSON transcoding |
| `ProtobufUtilTest#testWithNullEnumValue` | JSON transcoding |
| `ProtobufUtilTest#testWithWrongTypeEnumValue` | JSON transcoding |
| `ProtobufUtilTest#testCanonicalJSON` | JSON transcoding |
| `ProtobufUtilTest#testNumericPrimitives` | JSON transcoding |
| `ProtobufUtilTest#testJsonLong` | JSON transcoding |
| `ProtobufUtilTest#testEscaping` | JSON transcoding |
| `ProtobufUtilTest#test32BitsNumberBoundaries` | JSON transcoding |
| `ProtobufUtilTest#test64BitsNumberBoundaries` | JSON transcoding |
| `SerializationContextImplTest#testRegisterProtoFiles` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testTwoFilesWithErrorsAtOnce` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testTwoFilesWithErrorsSeparately` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testUnregisterMissingFiles` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testUnregisterFileWithErrors` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testFileCanExistWithSemanticErrors` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testFileCannotExistWithParsingErrors` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testFileCanExistWithParsingErrors` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testEnumConstantNameClashesWithOtherType1` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testEnumConstantNameClashesWithOtherType2` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `SerializationContextImplTest#testEnumConstantNameClashesWithOtherType3` | the .proto parser, descriptors and schema tools: no schema is parsed at run time, codecs are written in Rust |
| `MarshallingTest#testMarshallUserUsingInputStream` | reads from a java.io.InputStream; the port reads from a byte slice, and the byte-array method covers the same bytes |
| `MarshallingTest#testMarshallAccountUsingInputStream` | reads from a java.io.InputStream; the port reads from a byte slice, and the byte-array method covers the same bytes |
| `ProtobufUtilTest#testComputeMessageSize` | computes a size without writing; the port has no such call, a caller takes the length of the bytes |
| `UnknownFieldSetImplTest#testSerializationRoundtrip` | Java serialization of the set, which no message carries: Keycloak marshals its values with ProtoStream |
| `FullBufferReadTest#testFullArrayInputStreamMarshaller` | fullBufferInputStream(): a codec is handed its body as a byte slice |
| `FullBufferReadTest#illegalStateExceptionOnMixingReadWithFullBuffer` | the misuse of fullBufferArray(), which TagReader does not have |
| `SerializationContextImplTest#testRegisterImproperMarshaller1` | the registry checks a marshaller against its descriptor; the port reads no descriptor |
| `SerializationContextImplTest#testRegisterImproperMarshaller2` | the registry checks a marshaller against its descriptor; the port reads no descriptor |
| `GeneratedMarshallerTest#testGenericMessage` | a check the annotation processor generates into a marshaller; codecs are written in Rust |
| `GeneratedMarshallerTest#proto3NoNullFields` | the defaults generated code puts in place of an absent field; a hand-written codec chooses them itself |
| `GeneratedMarshallerTest#testMapOfStringToJson` | JSON transcoding |
| `GeneratedMarshallerTest#testMapOfUUIDToJson` | JSON transcoding |
| `GeneratedMarshallerTest#testMapOfMapOfUUIDToJson` | JSON transcoding |
| `GeneratedMarshallerTest#testMapOfMapToJson` | JSON transcoding |

## Stream methods not ported yet

Still owed; each is here with what stands in its way.

| Reason | Class | Methods |
|---|---|---|
| primitive streams (`mapToInt`, `mapToLong`, `mapToDouble`): the port sends no operation on them, and refuses one a Java node sends | `BaseStreamTest` | `testObjCollectorIntAverager`, `testObjCollectorIntStatistics`, `testIntAllMatch`, `testIntAnyMatch`, `testIntAverage`, `testIntCollect`, `testIntCount`, `testIntFindAny`, `testIntFindFirst`, `testIntForEach`, `testIntFlatMapForEach`, `testIntForEachOrdered`, `testIntForEachCacheInjected`, `testIntForEachBiConsumer`, `testIntFlatMapObjConsumerForEach`, `testIntIterator`, `testIntSortedIterator`, `testIntFlatMapIterator`, `testIntNoneMatch`, `testIntReduce1`, `testIntReduce2`, `testIntSummaryStatistics`, `testIntToArray`, `testIntSum`, `testIntMax`, `testIntMin`, `testIntSortedSkip`, `testIntSortedLimit`, `testLongAllMatch`, `testLongAnyMatch`, `testLongAverage`, `testLongCollect`, `testLongCount`, `testLongFindAny`, `testLongFindFirst`, `testLongForEach`, `testLongFlatMapForEach`, `testLongForEachOrdered`, `testLongForEachCacheInjected`, `testLongForEachBiConsumer`, `testLongFlatMapObjConsumerForEach`, `testLongIterator`, `testLongSortedIterator`, `testLongFlatMapIterator`, `testLongNoneMatch`, `testLongReduce1`, `testLongReduce2`, `testLongSummaryStatistics`, `testLongToArray`, `testLongSum`, `testLongMax`, `testLongMin`, `testLongSortedSkip`, `testLongSortedLimit`, `testDoubleAllMatch`, `testDoubleAnyMatch`, `testDoubleAverage`, `testDoubleCollect`, `testDoubleCount`, `testDoubleFindAny`, `testDoubleFindFirst`, `testDoubleForEach`, `testDoubleFlatMapForEach`, `testDoubleForEachOrdered`, `testDoubleForEachCacheInjected`, `testDoubleForEachBiConsumer`, `testDoubleFlatMapObjConsumerForEach`, `testDoubleIterator`, `testDoubleSortedIterator`, `testDoubleFlatMapIterator`, `testDoubleNoneMatch`, `testDoubleReduce1`, `testDoubleReduce2`, `testDoubleSummaryStatistics`, `testDoubleToArray`, `testDoubleSum`, `testDoubleMax`, `testDoubleMin`, `testDoubleSortedSkip`, `testDoubleSortedLimit` |
| a function given the cache by `CacheAware`: the port has only the `forEach` that takes the cache | `BaseStreamTest` | `testObjForEachCacheInjected`, `testObjKeySetForEachCacheInjected`, `testObjValuesForEachCacheInjected` |
| `sorted`, `skip`, `limit` and ordered `forEach` run on the originator over an iterator; not ported | `BaseStreamTest` | `testObjSortedList`, `testObjSortedCollector`, `testObjForEachOrdered`, `testObjSortedIterator`, `testObjSortedSkipIterator`, `testObjSortedLimitIterator`, `testObjPointlessSortMap` |
| `keySet`/`values` streams and `filterKeys`/`filterKeySegments`: the port has the entry stream only | `BaseStreamIteratorTest` | `testKeySetRemove`, `testKeySetStreamRemove`, `testValuesRemove`, `testValuesStreamRemove` |
| `keySet`/`values` streams and `filterKeys`/`filterKeySegments`: the port has the entry stream only | `BaseStreamTest` | `testObjKeySetMax`, `testKeySetIterator`, `testKeySetMapIterator`, `testKeySetFlatMapIterator`, `testObjValuesMax`, `testObjValuesIterator`, `testValuesMapIterator`, `testValuesFlatMapIterator`, `testKeySegmentFilter`, `testKeyFilter` |
| terminal operation not ported: `count`, `iterator`, `forEach` with the cache and the counting `collect` are | `BaseStreamTest` | `testObjAllMatch`, `testObjAnyMatch`, `testObjFindAny`, `testObjFindFirst`, `testObjMax`, `testObjMin`, `testObjNoneMatch`, `testObjReduce1`, `testObjReduce2`, `testObjReduce2WithMap`, `testObjReduce3`, `testObjToArray1`, `testObjToArray2`, `testObjMaxEmpty` |
| a `collect` other than the counting one | `BaseStreamTest` | `testObjCollect` |
| `forEach` with a plain consumer, which runs on the owner with no cache, and over `flatMap`: not ported | `BaseStreamTest` | `testObjForEach`, `testObjFlatMapForEach` |
| the iteration of a `flatMap`: not ported, `count` and `collect` over one are | `BaseStreamTest` | `testObjFlatMapIterator` |
| removal through the `keySet`, `values` and `entrySet` views and their iterators: not ported | `BaseStreamIteratorTest` | `testEntrySetRemove`, `testEntrySetStreamRemove` |
| `KeyValueFilterConverter`, the older iteration API: not ported | `BaseStreamIteratorTest` | `testFilterAndConverterCombined` |
| no test yet: an iteration gives the entry with its metadata | `BaseStreamIteratorTest` | `simpleTestIteratorWithMetadata` |
| no test yet: it holds the transfer or watches the remote calls, which needs a hook the in-memory cluster lacks for streams | `DistributedStreamIteratorTest` | `testIterationDuringInitialTransfer`, `testIteratorClosedWhenPartiallyIteratedLocal`, `testStayLocalIfAllSegmentsPresentLocallyWithReHash`, `testStayLocalIfAllSegmentsPresentLocallyWithoutRehash` |
| no test yet: a member lost while it reduces is asked again as for `count` | `DistributedStreamRehashTest` | `testNodeFailureDuringProcessingForCollect` |
| no test yet: expired entries are left out of a stream | `BaseStreamIteratorEvictionTest` | `testExpiredEntryNotReturned` |

## Types not modelled, out of scope

Wire types of 15.0.19 that the port does not read or write, and does not owe: a Keycloak 26.5.3 cluster never puts
them on the wire between its nodes. Keycloak's clustered caches are `DIST_SYNC` and `REPL_SYNC` without transactions
(`CacheConfigurator.getCacheConfiguration`), and its values are ProtoStream messages (`Marshalling`).

| Type | Why no Keycloak node sends it |
|---|---|
| Transactions: `GlobalTransaction`, prepare, commit, rollback and lock commands, `WriteSkewException` | only the local revision caches and the configuration of caches on an external server are transactional |
| `InvalidateCommand` | invalidation mode and L1, neither of which Keycloak configures |
| `InvalidateL1Command` | L1 is not configured |
| `GetKeyValueCommand` | runs on the node that reads; a remote read is a `ClusteredGetCommand` |
| `Flag` and `EnumSet` objects | a command carries its flags as a long bit set |
| `java.util.UUID` objects as keys or values (`UuidExternalizer`) | no clustered cache of Keycloak has them: its keys are strings and its own messages |
| Java arrays other than `byte[]` inside a Java serialization stream | Keycloak does not use Java serialization for keys or values |
