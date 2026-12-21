---
feature_ids: [F001]
related_features: []
topics: [storage, wiredtiger, oplog, y2038, migration]
doc_kind: design
created: 2026-12-22
---

# F001: Y2038 Oplog Key v2（切片 3：迁移状态机设计）

> Status: design-review | Owner: 宪宪_claude (cat-g52n4uq6) | Reviewer: 宪宪_review (cat-h4330yzw)
> 分支 `feature/y2038-oplog-key-v2`，HEAD `73d74de3`

## Why

2038-01-19 后 v1 编码 `(secs<<32)|inc` 符号位翻转（排序错乱）且 LogicalClock 2³¹ 守卫触发
40482 → 复制写全灭。切片 1 已落编码 v2 + LogicalClock 上限策略；切片 2 已落全树 14 站点分派
（`984fb575` + fixup `73d74de3`，复审全关闭）。切片 3 是**动持久化数据**的部分：v2 建表触发
+ v1 存量表迁移。co-creator 约束①：不做独立迁移工具，内置版本启动流程，升级自动迁移；
约束②已解除（接受中断，时长估算已交付：T_down ≈ 2 min 固定 + 现存量÷吞吐）。

## What

### 1. 时点与读写一致性（评审焦点③）

- **挂点**：`WiredTigerKVEngine::WiredTigerKVEngine`（`wiredtiger_kv_engine.cpp:419`）构造器末尾、
  `wiredtiger_open` 成功之后。
- 此时：WT recovery 已完成；MongoDB 层零 collection 打开（KVCatalog 的 RecordStore 由
  StorageEngineImpl init 在 KVEngine 创建**之后**才建立，`kv_catalog.cpp:318`）；单线程、无并发
  session；oplog journal 线程未启动。
- **一致性证明**：迁移窗口内不存在任何并发读写者 → 无需锁、无需 snapshot 协议，
  "v1→v2 转换期间读写一致性"按构造成立。
- `--repair` 模式跳过迁移（salvage 语义独立，不与之交互）。

### 2. 状态检测（state resolver）

- **探测器**：枚举 WT 元数据（`metadata:` cursor），凡 config 含 `oplogKeyExtractionVersion`
  的表即 oplog 数据表——该字段仅 `generateCreateString` oplog 分支写入
  （`wiredtiger_record_store.cpp:606-608`）+ 我们的 temp 表。
- **temp URI 确定性命名**：`table:oplog_migration_v2_staging`。不进 mongo catalog；catalog
  ident 空间是 `collection-*/index-*`（`kv_catalog.cpp:341-351`），无碰撞。
- final = marker 表中 URI ≠ temp 者；发现多于一张 → invariant fail（fail-closed，见 OQ-3）。

### 3. 状态机 S0~S3（对 v1.2 的一处修订 + 一处收窄）

v1.2 规则"final 缺失且无 temp → fassert"**误伤全新 dbpath**（新部署本来就没有 oplog 表），
修订如下：

| 态 | 判定 | 动作 |
|---|---|---|
| NOOP | 无任何 marker 表 | 返回（全新部署 / 无 oplog，合法态） |
| S0 | final=v1，无 temp | 跑守卫 → 执行迁移 |
| S1 | final=v1 + temp 存在 | drop temp → 按 S0 执行（拷贝中途崩溃） |
| S2 | final 缺失 + temp 存在 | 校验 temp marker=2 → 直接完成 rename → S3（drop 后 rename 前崩溃） |
| S3 | final=v2 | 残留 temp 则 drop（v2 已上线后的垃圾）；否则跳过 |
| X | catalog 原始扫描发现 `local.oplog.rs` 的 ns 条目但无任何 marker 表 | invariant fail（catalog 与 WT 不一致，fail-closed——v1.2 fassert 规则的正确收窄形） |

### 4. 迁移执行与崩溃窗口

单 session 串行执行：

1. **磁盘预检**：`File::freeSpace`（参照 `repl/oplog.cpp:589`）≥ 2× final 表 `.wt` 物理占用。
   不足 → **软拒绝**：severe 日志 + startupWarning，v1 继续服务（=升级前原行为，2038 前无损），
   下次启动自动重试（约束①语义）。
2. **用户索引守卫**：catalog 表原始读（ns→ident 映射存于一张 WT 表，条目 BSON 格式稳定
   `{ns, ident}`，`kv_catalog.cpp:370-372` 已核实；catalog 表 ident 名实现期坐实，见 OQ-4）。
   发现 `local.oplog.rs.` 前缀的非本体条目（用户索引）→ 软拒绝同上。依据：索引条目内嵌
   v1 RecordId，迁移后全部失效（评审 v1.1 补充项）。
3. **建 temp**：复制 final 的 WT metadata **原始 config 串**，仅替换
   `oplogKeyExtractionVersion=1` → `=2`——保证等价配置（评审核过的 `__rename_table`
   前提：temp 表用等价配置建，capped/app_metadata/type 随元数据整体迁移）。
   日志决策见 OQ-2。
4. **拷贝**：final forward cursor（v1 既有条目 secs<2³¹ 恒为正 → 有符号序 ≡ optime 序 →
   temp 可用 `bulk` cursor）；逐条 `oplogKeyToOptime(id, kV1)` → `keyForOptime(optime, kV2)`，
   两个 `StatusWith` 一律 `invariantOK`（N2，`assert_util.h:458`）；value 原样拷贝（编码只作用于
   key，BSON 不动）。解码失败 = 数据损坏 → abort 迁移 + drop temp + 软拒绝（**绝不猜编码**，
   与 39998 闸同一 fail-closed 原则）。
5. **checkpoint 屏障**：对 temp 表 checkpoint（`target=(table:...)`；支持性见 OQ-2，
   回退 = temp 表 `log=(enabled=true)`）。
6. **drop final**（remove_files=true）→ 7. **rename** temp → final 原 URI（ident 保持 →
   catalog 映射、SizeStorer 条目全部继续有效）。

| 崩溃窗口 | 落点态 | 重启行为 |
|---|---|---|
| W1 拷贝中 | S1 | drop temp 重来 |
| W2 拷贝完、checkpoint 前 | S1 | 同上 |
| W3 checkpoint 后、drop 前 | S1 | 同上（浪费一次拷贝，正确性无损） |
| W4 drop 后、rename 前 | S2 | 直接完成 rename |
| W5 rename 完 | S3 | 跳过 |
| W6 rename 元数据 vs 文件搬迁间 | 无中间态（WT meta-track 单 rename 原子，评审 v1.1 已核 `__wt_meta_track`） | 落 W4 或 W5 |

**承重墙**：drop final 只发生在 temp checkpoint 成功之后 ⇒ 到达 S2 必然 temp 完整持久 ⇒
rename 后数据完整。这是全状态机的数据安全不变量。

### 5. v2 建表触发（评审焦点①）

- `generateCreateString:606-608` oplog 分支由写 `=1` 改为写 `=2`（切片 2 复审确认
  "仍写 =1 预期，是切片 3 的输入"）。
- **决策：不加开关参数，版本即策略**——新部署与 initial sync 兜底建表
  （`initial_syncer.cpp:611`）一律 v2。约束①字面执行；无配置面 = 无混合状态要测。
- **跨版本安全性**：表编码是**每节点本地**属性。滚动升级中旧二进制节点自己的表是 v1
  （旧代码写 =1），新二进制节点 v2；复制线协议传 BSON，跨版本复制不受影响。
  旧二进制撞 v2 表 → fassert 39998 fail-fast（v1.1 评审已裁定接受）。
- 主路径（`initial_syncer.cpp:606` truncate）与软拒绝场景自洽：表存在即走 truncate /
  exists 分支，编码不变，条目按本表 `_oplogKeyVersion` 写入。

### 6. 明确不迁移的（证据落点）

- **OplogStones**：启动重建（`wiredtiger_record_store.cpp:146-164` 构造器 `_calculateStones`
  扫描计算，`:751` make_shared），无持久化表 → 不需要迁。
- **SizeStorer**：ident 经 rename 保持 → 条目继续有效；1:1 拷贝保证计数一致。
- **可见性 ULL / `_oplogMaxAtStartup`**：启动时从表重算（`oplog_manager.cpp:69` 路径，
  切片 2 已版本化）。
- **capped 配置**：由 catalog CollectionOptions 驱动，WT 表配置随元数据整体迁移。

## Acceptance Criteria

- [ ] AC-M1 rename 使用唯一性：模式 `->rename\(` 限定迁移文件，HEAD 计数 = 1 处（temp→final）。
      **P1 口径说明**：新增型 AC 的 baseline 天然 = 0，不能证明探测器活；按 P1 精神改用
      **合成对照**（对模式喂一个树内已知匹配行，必须命中），随码交付。
- [ ] AC-M2 建表版本单点：`oplogKeyExtractionVersion=` 写点恰 1 处且值为 2；
      对照 baseline `bed8bd91` 计数 >0（=1 时代）。
- [ ] AC-M3 无新增 v1 硬编码：复用 AC1-A/AC1-B，HEAD 1 注释 / 0，
      对照 baseline `bed8bd91` 8 / 1。
- [ ] AC-M4 include 扫描：新触碰文件逐文件计数（切片 2 AC4 方法论，含假阳性定性）。
- [ ] WT 级测试：`generateCreateString` 建的 v2 表 → 打开 RS 后 `oplogKeyVersion()==kV2`；
      v1 表 → kV1（评审清单项 2）。
- [ ] 状态机矩阵 T1~T8：NOOP（全新 dbpath）/ S0 happy（v1→v2，N 条记录 key 重编码、
      value 逐字节相同）/ S1（残留 temp）/ S2（drop final 模拟）/ S3+残留 / 磁盘守卫 /
      索引守卫 / 损坏 key abort。

## Dependencies

- 切片 1 编码权威（`oplog_hack.h` kV1/kV2、`kV2MaxSecs`）——已合。
- 切片 2 分派层（`loadOplogKeyVersion` 39998 闸、双向 helper）——已合。
- `kV2MaxSecs == kMaxUnsignedSecs` static_assert 留切片 4 接线处（既有约定，不进本 slice）。

## Risk

- **R-A**：WT `checkpoint(target=)` 版本支持性未验证 → OQ-2 有回退路
  （temp `log=(enabled=true)`，时长估算曲线本就按含 journal 放大计算）。
- **R-B**：catalog 原始读与 catalog 内部格式耦合——同 binary 内耦合，可接受；
  条目格式 `:370-372` 已核。
- **R-C**：软拒绝长期滞留（守卫不过 → 永远 v1）→ severe 日志 + startupWarning +
  发布说明要求处置；2038 前行为与升级前完全一致，无损。
- **R-D**：迁移是本特性唯一动持久化数据的环节；S2 承重墙论证必须逐行 review。

## Open Questions

- **OQ-1（co-creator）**：v2→v1 降级迁移是否入范围？推荐不入（状态机前向单向）；
  发布说明标注"迁移后降级：旧版本对 v2 表 fassert 39998 拒启"。
- **OQ-2**：WT `checkpoint(target=)` 支持性实现期验证；回退 = temp 表 log=(enabled=true)。
- **OQ-3**：marker 扫描发现 >1 张 final 表即 invariant fail 是否过严？（预期单节点仅
  `local.oplog.rs` 一张；多张 = 未知形态，宁可拒启）
- **OQ-4**：catalog 表 ident 名与原始打开方式，实现期坐实（`kv_catalog.cpp:318` 构造器
  已看，RS 由 storage engine init 传入）。
