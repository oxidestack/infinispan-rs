# 升级

<!-- languages:begin -->
[English](../../../guide/upgrading.md) · [Русский](../../ru/guide/upgrading.md) · **中文** · [Español](../../es/guide/upgrading.md)
<!-- languages:end -->
<!-- translation of docs/guide/upgrading.md: 36fe8a5e1dd0 -->

如何把项目从它所依赖的 infinispan-rs 版本升级到更新的版本。找到比你当前版本新的每个版本的章节，并按从旧到新的顺序逐一应用：从
0.1.0 升级到更高版本，意味着要应用中间每个版本的章节，再应用目标版本的章节。无需任何改动的版本也会明确说明。然后一步
[升级](#如何升级)到最新版本：从来不需要先安装某个中间版本。

每个章节列出该版本对你的代码的要求：**Action required** 下是需要在升级之前或同时进行的修改；**Deprecated**
下是目前仍然可用、但将在以后的版本中停止工作的内容；**Removed** 下是已经停止工作的内容。每个版本的其他所有变更见
[变更日志](https://github.com/oxidestack/infinispan-rs/blob/main/CHANGELOG.md)。只有正式版本才有章节：候选版本（`-rc.N`）在其
GitHub release 页面上说明，它带来的变更写在发布它的正式版本的章节下。

你所使用版本的文档也在本站上：每页顶部的版本选择器可在各版本之间切换，旧版本的页面会链接到最新版本中的同一页面。

## 如何升级

版本号遵循[语义化版本](https://semver.org/lang/zh-CN/spec/v2.0.0.html)。在 1.0 之前，新的次版本（从 0.1 到 0.2）可能更改
API；新的修订版本（从 0.1.0 到 0.1.1）不会。

1. 阅读下面比你当前版本新的每个版本的章节，并对你的代码做出相应修改。
2. 修改你的 `Cargo.toml` 中的版本（`infinispan-rs = "0.2"`），或者对于修订版本，运行 `cargo update -p infinispan-rs`。
3. 运行 `cargo build` 和你的测试。**Action required** 中编译器能够发现的修改会在这里暴露出来；其余的是行为上的变化，
   章节中会说明如何检查。
4. 集群逐个节点升级。每个版本都使用它所移植的 Infinispan 版本的线路协议，因此它的节点、上一个版本的节点以及该 Infinispan 版本的 Java 节点可以组成同一个集群。移植了不同 Infinispan 版本的发布会在 **Action required** 中说明，并解释这对混合集群意味着什么。

## 升级到 0.2.0（尚未发布）

Infinispan 15.0.19.Final 与 ProtoStream 5.0.14.Final 的移植。它在 `v15` 分支上进行中：行为仍然是 14.0.35 移植的行为，本节会随
每个迁移完成的部分而增加。需要 Infinispan 14.0.35 的项目请继续使用 `0.1.x`。

### Action required

- 按路径构建的检出需要把 jgroups 的 `v5.3` 分支（`0.2.x` 版本线）放在 `../jgroups-rs`。
- `0.1` 节点组成的集群不能逐个节点升级到 `0.2`：Infinispan 15 和 JGroups 5.3 改变了线路格式。请计划重启整个集群，并且在移植
  完成之前，不要指望 Java 14.0.35 或 15.0.19 节点能加入本分支的节点。
- `ConsistentHash` 新增了 `Distributed` 变体，`ConsistentHash::as_replicated` 现在返回 `Option`：请对哈希做模式匹配，
  或调用 `ConsistentHash` 为两种哈希提供的方法。`ConsistentHashFactoryKind` 新增了 `TopologyAwareSync` 和 `Default`，
  `DefaultConsistentHash::locate_owners_for_segment` 返回 `Owners` 视图而不再是切片。编译器会指出每一处。
- `CacheConfig` 新增了字段 `mode`、`num_owners`、`capacity_factor` 和 `groups`，`CacheTransport` 新增了必须实现的方法
  `send`（不需要应答的命令）。请用 `CacheConfig::new` 创建 `CacheConfig` 再修改所需的值，并在自己的传输实现中加上 `send`；
  编译器会指出每一处。`CacheRpcPayload` 新增了变体 `BackupWrite` 和 `Ack`。
- `WriteCommand` 新增了变体 `PutMap`（即 `putAll`：它没有单一的 `key` 和 `segment`），`BackupOperation` 新增了变体
  `PutMap`，`ResponseValue` 新增了变体 `Map`。对它们做 `match` 时需要补上新分支。

### Deprecated

无。

### Removed

无。

## 升级到 0.1.0（首个版本，2026-11-19）

infinispan-rs 的首个版本：Infinispan 14.0.35.Final 中集群 `REPL_SYNC` 缓存所用的部分，在线路协议层面与该版本的 Java 节点互通。没有可以升级的旧版本。

### Action required

无。

### Deprecated

无。

### Removed

无。
