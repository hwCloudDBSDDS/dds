---
feature_ids: [F001]
related_features: []
topics: [storage, wiredtiger, oplog, y2038, migration]
doc_kind: design
created: 2026-12-22
---

# F001: Y2038 Oplog Key v2（切片 3：迁移状态机设计）

> Status: **slice 3 关闭**（round 3 复审放行 9/9；fixup 现 HEAD `d203e541`）；slice 4 时钟天花板接线随稿 | Owner: 宪宪_claude (cat-g52n4uq6) | Reviewer: 宪宪_review (cat-h4330yzw)
> 分支 `feature/y2038-oplog-key-v2`；全分支 author 已重写为 DutXxw（SHA 映射见修订记录 round 3）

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
- `--repair` 模式跳过迁移（salvage 语义独立，不与之交互）；`_readOnly` 跳过迁移——只读连接上
  create/drop/rename 必失败、节点起不来（评审 D2）；`_ephemeral` 同跳（无持久表可迁）。
  三者在挂点处一并门控。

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
| 孤儿 | marker 表存在但 catalog 无 `local.oplog.rs` 条目 | 跳过（不迁不删，severe 日志；评审 N2） |

### 4. 迁移执行与崩溃窗口

单 session 串行执行：

1. **磁盘预检**：`File::freeSpace`（参照 `repl/oplog.cpp:589`）≥ **3×** final 表 `.wt` 物理占用
   （staging 副本 + journal 增长 ≈1×——D1 修订后 staging 保持 logged，评审 N4——+ 余量）。
   不足 → **软拒绝**：severe 日志（本树无 startup_warning 机制，落地为 severe 日志），
   v1 继续服务（=升级前原行为，2038 前无损），下次启动自动重试（约束①语义）。
2. **用户索引守卫**：catalog 表原始读（ns→ident 映射存于一张 WT 表，条目 BSON 格式稳定
   `{ns, ident}`，`kv_catalog.cpp:370-372` 已核实；catalog 表 ident 名实现期坐实，见 OQ-4）。
   round 2 评审 C1【Critical】：索引 ident **内联在集合条目自身**的顶层 `idxIdent` 子对象
   （`{<indexName>: <ident>}`，`putMetaData kv_catalog.cpp:495-513` 写入、`getIndexIdent
   :445-446` 读取；`newCollection` 初始条目不带该字段 `:406-411`）——**不存在**
   `local.oplog.rs.<idx>` 形式的独立 catalog 条目，原"前缀扫描"方案是死码。修订：守卫 =
   oplog 条目 `idxIdent` 为非空子对象 → 软拒绝同上。依据：索引条目内嵌 v1 RecordId，
   迁移后全部失效（评审 v1.1 补充项）。
3. **建 temp**：复制 final 的 WT metadata **原始 config 串**，仅替换
   `oplogKeyExtractionVersion=1` → `=2`，**不碰 `log=`**（评审 D1【Critical】：WT rename 把
   config 串原样搬到新 URI，而 `generateCreateString:613-618` 把 `log=(enabled=…)` 写进表
   config、`useTableLogging` 三条路径对 oplog 恒 true——temp 带 `log=(enabled=false)` 过
   rename 就是生产 oplog 的持久性回归。"等价配置"承诺由 AC-M5 执行）。
   `log=(enabled=false)` 加速方案整体废弃；`WiredTigerUtil::setTableLogging`
   （`wiredtiger_util.cpp:550`）若能在 rename 前安全翻回，加速可追回——留作后续调优，本版不做。
4. **拷贝**：final forward cursor（v1 既有条目 secs<2³¹ 恒为正 → 有符号序 ≡ optime 序 →
   temp 可用 `bulk` cursor）；逐条先显式查 `repr >= 0`（评审 N1：`oplogKeyToOptime` 内部
   `invariant(repr >= 0)`——裸解码遇负 key 会崩进程且 temp 来不及 drop → 重启 S1 → 再崩
   **崩溃循环**；显式检查 → abort + drop temp + 软拒绝），再 `oplogKeyToOptime(id, kV1)` →
   `keyForOptime(optime, kV2)`（round 2 评审 M1：本树**无** `invariantOK` 包装宏，
   `assert_util.h:452-462` 是 `invariantWithLocation(StatusWith<T>)` 模板本身——`StatusWith`
   用显式 `isOK()` 检查；重编码失败与负 key 走同一 abort + drop temp + 软拒绝清理路径，
   抽 `abortCopy` helper 两处共用，评审 m1）；
   `dassert(extractKey(value, kV2) == 重编码 key)` 交叉验证 key 与文档自身 `ts` 字段
   （评审 N5，零成本保险）；value 原样拷贝（编码只作用于 key，BSON 不动）。
   损坏即软拒绝，**绝不猜编码**（与 39998 闸同一 fail-closed 原则）。
5. **持久化屏障**：`session->checkpoint(nullptr)`，round 2 评审 C2/C3 定稿（替换 round 1
   的 `log_flush("sync=on")`）：
   - C2【Critical】：WT 3.1.1 的 bulk 路径（`__wt_bulk_insert_row` → reconcile →
     `__wt_bt_write`）**不产生任何 journal record**（`rec_write.c`/`bt_io.c`/`cur_bulk.c`
     零 `__wt_txn_log_op` 命中，阳性对照 `row_modify.c:209`=1）——`log_flush` 只 sync
     已记录的 DDL，bulk 数据页既不在 journal 也不在任何 checkpoint，W4 崩溃恢复后 staging
     是空表 → rename 出**空的生产 oplog**（静默丢整表）。
   - C3：journal 关闭时 `log_flush` 返回 EINVAL（WT `session_api.c` 拒绝）→ 升级即崩溃
     循环；无条件 checkpoint 两种形态都成立（树内先例
     `wiredtiger_session_cache.cpp:293`，`isDurable()` 守卫外的 checkpoint 分支）。
   - **rename 后补一次 checkpoint**（C3）：无 journal 时 drop/rename 元数据在下次
     checkpoint 前不落盘，崩溃会回到"final 存在但 `.wt` 已删"的 open ENOENT 崩溃循环；
     此时仅元数据脏，成本近零。S2 完成态的 rename 后同样补一次。
   staging 叶子页 bulk 已写盘，checkpoint 主要把它们发布进文件元数据，相对拷贝成本很
   低——S2 承重墙的成立条件。
6. **drop final**（remove_files=true）→ 7. **rename** temp → final 原 URI（ident 保持 →
   catalog 映射、SizeStorer 条目全部继续有效）。

| 崩溃窗口 | 落点态 | 重启行为 | journal 关闭的残余窗口（评审 m4） |
|---|---|---|---|
| W1 拷贝中 | S1 | drop temp 重来 | `create staging` 未 checkpoint 即崩 → 孤儿 `oplog_migration_v2_staging.wt.N`（WT `block_open.c:38-59` 对 EEXIST rename-aside 让路，非崩溃循环；磁盘泄漏，接受） |
| W2 拷贝完、屏障前 | S1 | 同上 | staging 数据页未入任何 checkpoint，残余同 W1 |
| W3 屏障后、drop 前 | S1 | 同上（浪费一次拷贝，正确性无损） | 无额外残余 |
| W4 drop 后、rename 前 | S2 | 直接完成 rename | drop/rename 元数据在 checkpoint#2 前不落盘；窗口内崩溃可回到引用已删 `.wt` 的元数据态 → 重启 open ENOENT 循环 |
| W5 rename 完 | S3 | 跳过 | checkpoint#2 前崩溃 → rename 回滚，重启按 S1 重做（v1 数据仍在，正确性无损） |
| W6 rename 元数据 vs 文件搬迁间 | 无中间态（WT meta-track 单 rename 原子，评审 v1.1 已核 `__wt_meta_track`） | 落 W4 或 W5 | 同左 |

**承重墙**：drop final 只发生在 temp checkpoint 成功之后 ⇒ 到达 S2 必然 temp 完整持久 ⇒
rename 后数据完整。这是全状态机的数据安全不变量。

**m4 补注（journal 关闭，round 3 评审）**：上表"重启行为"以 journal 开启为前提（DDL 经
journal 即时持久）。`journal.enabled=false` 时 drop/rename/abortCopy 清理 drop 的元数据要
到下一次 checkpoint 才落盘：rename 后补的 checkpoint#2 把不一致窗口从"至下次周期
checkpoint（~60s）"缩到毫秒级，但**没有关闭**——W4/W5 与 abortCopy 的 drop 在
checkpoint#2 前崩溃仍可能留下引用已删 `.wt` 的元数据 → 重启 open ENOENT 循环。这是
journal 关闭下任何 DDL 的固有性质（MongoDB 自身 drop/renameCollection 同样暴露），不属
本模块可修；运维含义进发布说明。

### 5. v2 建表触发（评审焦点①）

- `generateCreateString:606-608` oplog 分支由写 `=1` 改为写 `=2`（切片 2 复审确认
  "仍写 =1 预期，是切片 3 的输入"；常量 `oploghack::kCurrentOplogKeyVersion` 单点定义于
  `oplog_hack.h`，建表与迁移 staging 共用）。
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

## Slice 4：时钟天花板接线（2026-12-22 随稿）

切片 1 的策略默认值 `_maxSupportedSecs = kMaxSignedInt`（2038 上限，保护 v1 表）在本地
oplog 表确认为 v2 后抬升：

- **static_assert 接线**（切片 1 既有约定）：`oplog.cpp`——唯一同时消费
  `oploghack::kV2MaxSecs` 与 `LogicalClock::kMaxUnsignedSecs` 的 TU，编译期钉死等宽。
- **抬升点**：`raiseLogicalClockCeilingForV2Oplog`（`oplog.cpp` 匿名 ns）读**已打开**
  record store 的 `oplogKeyVersion()`（与 39998 闸同一事实源），kV2 →
  `setMaxSupportedSecs(kMaxUnsignedSecs)`。调用点恰 2 处：
  1. `createOplog` 既有表路径——`acquireOplogCollectionForLogging` 之后、
     `initTimestampFromOplog` 回放之前（replset 与 standalone 共用此函数；
     `ReplicationCoordinatorExternalStateImpl:407` / `StorageInterfaceImpl:378` /
     `initial_syncer:611` 全部经此）；
  2. 新建表路径——createCollection 提交后（新表必为 v2）。
- **保持保守的情形（=升级前行为，无损）**：v1 表（迁移软拒绝：磁盘不足/索引守卫/负
  key）→ 不抬升，40482/40483 闸维持；非 WT 引擎（`oplogKeyVersion()` 默认 kV1）→ 不抬升。
- **时序不变量**：抬升必须先于 oplog 尾部进 clock（`initTimestampFromOplog` →
  `setClusterTimeFromTrustedSource` 的 40483）与任何复制 advanceClusterTime——否则
  2038+ 尾部会在抬升前触发 40483 拒启。两调用点均满足。
- **测试钉码**（评审 m5）：`FassertsWhenCatalogOplogHasNoMarker` → 39992、
  `FassertsOnUnknownMarkerVersion` → 39992、`FassertsOnForeignStaging` → 39993
  （按实码落点：X 态 `wiredtiger_oplog_migration.cpp:497` 与未知版本 `:505` 都是 39992；
  `39990` 是 catalog 表整体缺失分支 `:428`，上述三测试未覆盖）。观察项：39990/39991
  有码无测，是否补测由下轮评审裁定，不扩本稿 scope。

### 外部条件清单（slice 4"完成"声明与 merge 的前置，P5）

1. **测试二进制执行**（结构级验证不替代运行时，评审 round 3 指定）：
   ```
   scons build/optimal/mongo/db/storage/wiredtiger/storage_wiredtiger_oplog_migration_test \
               mongo/db/storage/oplog_hack_test mongo/db/logical_clock_test
   build/optimal/mongo/db/storage/wiredtiger/storage_wiredtiger_oplog_migration_test
   ```
   重点：T2 config 串回环、logged 表上 bulk 游标能否打开、T7/T11 断言方向。
2. **mongod 级 kill -9 崩溃测试**：W1~W6 逐窗口真实复现（round 2 评审 m2 遗留，
   in-process 测试无法替代 kill -9 的持久化语义）。
3. **OQ-1（co-creator）**：v2→v1 降级迁移是否入范围——slice 4 交付时一并上浮。

AC-S4（随稿新增）：

- [ ] AC-S4-1 static_assert 等宽钉死在 `oplog.cpp`（编译期成立即过；两常量分属
      storage/db 两目录、本 TU 为唯一双头文件消费点的标注已在注释）。
- [ ] AC-S4-2 `raiseLogicalClockCeilingForV2Oplog` 调用点恰 2 处，均在 clock 回放/advance
      之前；v1 表与非 WT 引擎路径不抬升。
- [ ] AC-S4-3 三处 fail-closed 测试钉码 39992/39992/39993（`ASSERT_THROWS_CODE`，
      `unittest.h:138`）。
- [ ] AC-S4-4 include 扫描：`oplog.cpp` 新增 `oplog_hack.h` 1 处；`getRecordStore()`
      使用有树内先例（`oplog.cpp:167`，record_store.h 传递可见）。

## Acceptance Criteria

- [ ] AC-M1 WT 层 rename 使用唯一性：模式 `->rename\(` 限定迁移文件，HEAD 计数 = **2 处**
      （S0/S1 初始 rename + S2 完成态补 rename）；WT 层无其他使用点。阳性对照：baseline
      `bed8bd91` 同模式在 `jstests.cpp`/`engine.cpp` 有非 WT 同形命中（>0，探测器活）。
- [ ] AC-M2 建表版本单点：`oplogKeyExtractionVersion=` 写点恰 1 处且值为 2；
      对照 baseline `bed8bd91` 计数 >0（=1 时代）。
- [ ] AC-M3 无新增 v1 硬编码：复用 AC1-A/AC1-B，HEAD 1 注释 / 0，
      对照 baseline `bed8bd91` 8 / 1。
- [ ] AC-M4 include 扫描：新触碰文件逐文件计数（切片 2 AC4 方法论，含假阳性定性）。
- [ ] AC-M5 等价配置（评审 D1）：迁移后 final 的 WT config 串 == 迁移前 config 串，
      唯 `oplogKeyExtractionVersion` 不同（harness 读 `metadata:` 前后对比）。
- [ ] WT 级测试：`generateCreateString` 建的 v2 表 → 打开 RS 后 `oplogKeyVersion()==kV2`；
      v1 表 → kV1（评审清单项 2）。
- [ ] 状态机矩阵（落码实现为 11 例）：NOOP（全新 dbpath）/ S0 happy（v1→v2，key 重编码、
      value 逐字节相同、AC-M5）/ S1（残留 temp）/ S2（drop final 模拟；round 2 评审 m2
      如实标注：in-process 只覆盖 rename 路径，W4 持久性靠 checkpoint + logged DDL 构造
      保证，mongod 级 kill -9 真实崩溃测试列入切片 4 外部条件清单）/ S3+残留 /
      孤儿跳过（N2）/ 索引守卫（round 2 评审 C1：测试改为往 oplog 条目写 `idxIdent`
      子对象，编码真实目录格式）/ 负 key 软拒绝（N1）/ catalog 有 oplog 无 marker 拒启（X）/
      未知版本（39992）/ 异物 staging 拒启（39993）。磁盘守卫依赖宿主空间，代码评审覆盖。

## Dependencies

- 切片 1 编码权威（`oplog_hack.h` kV1/kV2、`kV2MaxSecs`）——已合。
- 切片 2 分派层（`loadOplogKeyVersion` 39998 闸、双向 helper）——已合。
- `kV2MaxSecs == kMaxUnsignedSecs` static_assert —— 已于 slice 4 接线（`oplog.cpp`，
  双常量的唯一同 TU）。

## Risk

- **R-A（已消解，round 2 再修订）**：原 `checkpoint(target=)` 支持性风险消失；屏障形态
  随 round 2 评审 C2/C3 定为**无条件全量 `checkpoint(nullptr)`**（bulk 数据页不经 journal、
  `log_flush` 在 journal 关闭时 EINVAL，见 §4.5；树内先例
  `wiredtiger_session_cache.cpp:293`）。
- **R-B**：catalog 原始读与 catalog 内部格式耦合——同 binary 内耦合，可接受；
  条目格式 `:370-372` 已核。
- **R-C**：软拒绝长期滞留（守卫不过 → 永远 v1）→ severe 日志 + startupWarning +
  发布说明要求处置；2038 前行为与升级前完全一致，无损。
- **R-D**：迁移是本特性唯一动持久化数据的环节；S2 承重墙论证必须逐行 review。

## Open Questions

- **OQ-1（co-creator）**：v2→v1 降级迁移是否入范围？推荐不入（状态机前向单向）；
  发布说明标注"迁移后降级：旧版本对 v2 表 fassert 39998 拒启"。
- **OQ-2（已消解）**：D1 修订落地——staging 恒继承 final config（含 `log=(enabled=true)`），
  `log=(enabled=false)` 加速废弃；见 §4.3。
- **OQ-3（已采纳 N3）**：多张 marker 表 → 拒启（fassert 39991），报错列出全部 marker URI
  （含遗留 `local.oplog.$main` 的命中情形）。
- **OQ-4（已坐实）**：catalog 表 = `table:_mdb_catalog`（`kv_storage_engine.cpp:56` 固定
  字符串），KV 层原始 cursor 直接可开；条目 `{ns, ident}` 格式已核（`kv_catalog.cpp:370-372`）。

## 修订记录

- **2026-12-22 round 1（评审 @宪宪_review）**：D1（staging 恒继承 final config，删
  `log=(enabled=false)` 加速，屏障改 `log_flush("sync=on")`，新增 AC-M5）+ D2（`_readOnly`
  跳过）落稿；N1（负 key 显式检查防崩溃循环）/ N2（孤儿态）/ N3（拒启报错列全 URI）/
  N4（磁盘预检升 3×）/ N5（`dassert` 交叉验证）随稿并入。startupWarning 落地为 severe
  日志（本树无 startup_warning 机制）。
- **2026-12-22 round 2（落码 `13793497` 复审 @宪宪_review，fixup 交付）**：
  C1【Critical】索引守卫改 `idxIdent` 子对象检测（原 `local.oplog.rs.<idx>` 前缀扫描是
  死码——索引 ident 内联在集合条目自身，T7 同步改造为编码真实目录格式）；C2【Critical】
  屏障改无条件 `checkpoint(nullptr)`（bulk 路径零 journal record，`log_flush` 承不了
  W4 承重墙）；C3【Critical】journal 关闭时 `log_flush`=EINVAL 崩溃循环，并入 C2 修法，
  rename 后补 checkpoint；M1 本树无 `invariantOK`（改显式 `isOK()`，staging 无 marker 走
  39993）；M2 `OplogKeyVersion` 裸名加 `using oploghack::OplogKeyVersion`；M3 四个
  fail-closed 码统一 `msgasserted`（带消息、`DBException` 可被测试断言，`fassertFailed`
  是 `std::abort()`）；m1 重编码失败并入 `abortCopy` 共用清理路径；m2 T4 如实标注覆盖
  范围；m3 feature-doc 注释修正（`ns` 故意带 null 值，`kv_catalog.cpp:290-291`）。
- **2026-12-22 round 3（slice 3 复审放行 + slice 4 接线 @宪宪_claude，随稿）**：fixup 复审
  9/9 关闭（C1~C3/M1~M3/m1~m3 ✓），reviewer 另对 WT 源码坐实 N-a（`__wt_bulk_wrapup
  :3936-3939` 显式标脏 → 默认 checkpoint 不跳过 bulk 树，C2 屏障承重成立）与 N-b
  （`block_open.c:38-59` EEXIST rename-aside → 无崩溃循环，孤儿 `.wt.N` 接受）；m4 W 表
  加"journal 关闭"列、m5 测试钉码随稿落地。同日全分支 author 重写（co-creator 指令，
  CatG52n4uq6-GLM-5.3-flash → DutXxw <1770947152@qq.com>）：9 commit 前向重放，树内容
  不变（本文档 7 行 SHA 引用随改重映射），消息/文档旧 SHA 零残留，日期保留；映射：
  619e41bd→bed8bd91 / 18c00f4d→d54051ce / c395a936→03eb985d / 8e803517→c2f64fa7 /
  01e11059→984fb575 / b64619d3→73d74de3 / d34f7d67→4b7cfdb8 / 5b00fee5→13793497 /
  5dfe81b3→d203e541。报告用语更正：本树无 `MsgAssertionException`，实际类型
  `error_details::NonspecificAssertionException`（评审 round 3 更正）。
