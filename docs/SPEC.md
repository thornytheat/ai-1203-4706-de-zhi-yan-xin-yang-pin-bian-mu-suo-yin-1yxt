# 地质岩芯样品编目索引契约规范（SPEC）

## 1. 领域模型与数据契约

### 1.1 钻孔岩芯样品记录（`CleanedCoreSample` / `ManifestSampleRow`）

| 字段 | 类型 | 约束与单位 | 说明 |
|---|---|---|---|
| `sample_id` | `str` | 非空唯一主键 | 岩芯样品编号，例如 `CORE-ZK204-003` |
| `borehole_id` | `str` | 非空大写规范化 | 钻孔编号，例如 `ZK-204` |
| `top_m` | `float` | `0.0 <= top_m < bottom_m` | 岩芯段顶深（米），半开区间左端点（含） |
| `bottom_m` | `float` | `bottom_m <= max_borehole_depth_m` | 岩芯段底深（米），半开区间右端点（不含） |
| `lithology` | `str` | 非空 | 岩性命名与蚀变特征 |
| `minerals` | `tuple[str, ...]` | 去重有序元组 | 主要伴生/蚀变矿物清单 |
| `bulk_density` | `float` | `[1.0, 8.5]` g/cm³ | 岩芯容重测量值 |
| `recovery_pct` | `float` | `[0.0, 100.0]` % | 岩芯采取率百分比 |
| `description` | `str` | UTF-8 文本 | 地质编录原始描述，保留精确字符跨度 |
| `batch_code` | `str` | 非空 | 编目批次号 |
| `state` | `str` | `active` / `retracted` | 清单记录生命周期状态 |
| `row_version` | `int` | `>= 1` 严格递增 | 乐观锁版本号，防陈旧更新覆盖 |

### 1.2 半开孔深区间语义

- 所有钻孔岩芯段与检索深度窗统一采用半开区间 `[top_m, bottom_m)`。
- 单点测深 `depth_m` 归属判定为 `top_m <= depth_m < bottom_m`。
- 两区间 `[a, b)` 与 `[c, d)` 的重合长度定义为 `max(0.0, min(b, d) - max(a, c))`。
- 相邻孔深分段如 `[0.0, 45.5)` 与 `[45.5, 120.0)` 在端点 `45.5` 交集为 `0.0`，连续切分后所有分桶重合米数总和严格守恒。

## 2. 倒排世代与勘误回滚状态机

1. **增量发布（`build_and_publish_epoch`）**
   - 校验阶段计算图 `BUILD_GRAPH` 无环。
   - 过滤 `state == 'retracted'` 及 Tombstone 集合，按 `segment_size` 切分不可变倒排分段。
   - 将原 `is_live = 1` 世代置零，插入新世代记录并清空旧内存缓存。
2. **缓存命中与配置失效（`acquire_index`）**
   - 缓存键由 `epoch:{epoch_id}|cfg:{digest_rerank_profile(profile)}` 唯一确定。
   - 任意切词开关或权重参数修改都会改变 `config_digest`，自动淘汰该世代旧配置缓存并重新物化索引。
3. **勘误撤回回滚（`execute_revert`）**
   - 校验 `errata_id`、`reason`、`retracted_sample_ids` 及 `target_epoch <= live_epoch`。
   - 将撤回样品状态标记为 `retracted` 并记入累积 Tombstone 集；从 `target_epoch` 恢复未被撤回样品为 `active`。
   - 主动清空倒排内存缓存并签发严格递增的新世代 `after_epoch > before_epoch`，持久化至 `errata_reverts`。

## 3. 数值稳定重排与空集评估约定

- **LogSumExp 与 Softmax**：计算 `scaled_i = logit_i / temperature`，先减去局部最大值 `peak = max(scaled)` 再指数求和，保证极端 `±500` 输入不产生 `Inf`/`NaN`，概率和恒为 `1.0`。
- **批不变性（Batch Invariance）**：批检索与批重排均对变长样本构造显式 `valid_mask`，仅在有效位上进行打分与归一化，禁止引入批内跨查询统计量，确保 `batch=1` 与混长拼批误差 `< 1e-6`。
- **空正样本与空命中评估**：
  - 标注正样本为空的查询记为 `status = "NO_POSITIVE_LABELS"`，对应单条指标为 `None` 并计入 `empty_positive_queries`，不参与除零运算。
  - 全部查询无正样本时批状态返回 `ALL_EMPTY_POSITIVES` 且宏/微平均归零，杜绝全负桶假高分。

## 4. 谱系快照与 HTTP / CLI 协议

### 4.1 原子 JSON 快照

- 每次 `PUBLISH`、`SEARCH`、`SEARCH_BATCH`、`REVERT` 均记录至 SQLite `lineage_events` 并调用 `write_json_atomically`（同目录临时文件 + `fsync` + `os.replace`）落盘至 `CORE_INDEX_ARCHIVE_DIR`。
- 快照包含 `payload_sha256`、`epoch_id`、`revert_seq`、`config_digest`，可通过 `verify_snapshot_integrity` 随时核验文件未被截断或篡改。

### 4.2 HTTP 诊断接口（默认容器端口 `8000`，Compose 映射 `18325:8000`）

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/healthz` | 返回 WAL 状态、`live_epoch_id`、`config_digest`、`revert_seq` 与活跃样品计数 |
| `GET` | `/routes` | 返回全部已注册 HTTP 路由清单 |
| `GET` | `/api/epochs` | 返回历史世代列表与当前生效世代 |
| `GET` | `/api/lineage` | 返回谱系台账统计与最近谱系事件 |
| `POST` | `/api/ingest` | 接收 `records`、可选 `expected_versions`，完成清洗、落库与新世代发布 |
| `POST` | `/api/search` | 支持单条或 `queries` 批量半开孔深区间检索与重排 |
| `POST` | `/api/revert` | 接收勘误撤回指令，执行世代原子回滚并写入谱系快照 |

### 4.3 CLI 子命令

- `serve`：启动多线程 HTTP 服务。
- `ingest`：清洗并入库 TSV 岩芯台账，输出清洗条数、隔离脏行、锁冲突与新世代信息。
- `search`：按孔深半开区间与岩性词元执行检索重排。
- `revert`：根据勘误通知 JSON 执行撤回回滚。
- `pickup`：签发（`--action issue`）、回查（`--action recall`）、归档中断恢复（`--action resume`）领样回执。
- `lineage`：查看谱系事件与快照完整性核验结果。
- `demo`：一键执行基线入库、增量发布、脏数据隔离、勘误撤回回滚与谱系核验演示。

## 5. 领样回执（M8）

### 5.1 回执生命周期与幂等

- 一张查样单（`ticket_id`）至多一张回执；`pickup_receipts.ticket_id` 有唯一约束。
- 签发请求由检索条件（`query_text`/`borehole_id`/`top_m`/`bottom_m`/`required_minerals`/`top_k`）生成 `request_fingerprint`，与单据号共同派生确定性 `receipt_id`。
- 超时后重试同一查样单：命中既有回执即回放（`replayed=true`），**不新增回执**、不重新检索、不改变冻结榜单。
- 同一单据改写检索条件再提交：以 `TICKET_REQUEST_MISMATCH` 拒绝，须开新单据号。
- 回执状态：`SIGNED` / `ARCHIVE_PENDING`（库内已冻结但快照未落盘）/ `RECOVERED`（经恢复核验）/ `BLOCKED_UNVERIFIED` / `REDO_REQUIRED`。

### 5.2 冻结载荷

签发时固化的载荷包含：检索条件、重排配置、`epoch_id`、`config_digest`、`revert_seq`、签发时间与经办人，以及每条命中的 `rank`、`sample_id`、`top_m`、`bottom_m`、岩性/矿物/批次、`overlap`、`confidence`、`state_at_issue`、`row_version_at_issue`，并登记签发时的谱系 `SEARCH` 事件号。载荷以 `payload_sha256` 绑定：数据库行内自摘要 + 归档目录 `pickup_{receipt_id}.json` 原子信封双写。

### 5.3 回查（`recall`）

- 回查**始终**按签发时冻结的孔深与命中顺序返回，不按当前生效世代重新检索；即便样品已撤回/改版，原榜条目与顺序保持不变。
- 另行输出 `drift`：逐条对比冻结值与当前账本，标记 `STATE_RETRACTED_AFTER_ISSUE`、`CATALOG_REVISED_AFTER_ISSUE`（孔深/岩性/矿物/批次变化）、`MISSING_FROM_CATALOG`。
- 处置码 `disposition`：`CONTINUE_PICKUP`（无漂移）/ `CONTINUE_WITH_EXCEPTIONS`（可继续原榜，但漂移样品须人工复核）/ `BLOCKED_UNVERIFIED`（证据未核实）/ `REDO_REQUIRED`（无法还原）。

### 5.4 归档中断恢复（`resume`）

按剩余证据判定，优先级如下：

1. 数据库冻结载荷自摘要通过，且原子快照通过：交叉比对 `payload_sha256`，一致则原榜核实。
2. 仅数据库自摘要通过：用谱系 `SEARCH` 事件复核孔深与命中顺序，通过则原榜核实并补写归档快照（`archive_rebuilt=true`）。
3. 仅快照通过：复核谱系一致后，用快照重建数据库行（`db_row_restored=true`）。
4. 有残留证据但摘要/信封/谱系不一致：`BLOCKED_UNVERIFIED`，`pickup_allowed=false`，不得按它领样。
5. 数据库与归档均无可用证据：`REDO_REQUIRED`，须整单重查并重新签发；回执明确提示重查结果属新榜单，**不得当作原单结果领取**。

`resume` 的响应包含 `disposition`、`disposition_label`、`pickup_allowed`、`evidence`（逐项证据码与结论）与 `drift`，即回执所需的「处置与依据」。

### 5.5 HTTP 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/api/pickup/issue` | 签发领样回执；同一单据重试幂等回放 |
| `POST` | `/api/pickup/recall` | 回查：冻结孔深与命中顺序 + 勘误/改版漂移 |
| `POST` | `/api/pickup/resume` | 归档中断恢复：处置、依据与是否允许领样 |
