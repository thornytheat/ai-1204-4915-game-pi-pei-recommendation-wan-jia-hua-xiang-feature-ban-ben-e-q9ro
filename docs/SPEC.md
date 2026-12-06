# 系统契约与数据规范（game_match_features）

## 1. 模块依赖拓扑（严格 DAG）

```text
core.profile_wal_db
  ├── season_shard_reader (M1)
  ├── rating_ver_bridge   (M2)
  ├── ttl_eviction_manager (M3) ──> M1.contracts
  ├── stale_stat_detector  (M4) ──> M1.contracts, M2.contracts, M3.contracts
  ├── tier_baseline_fallback (M5) ──> M2.contracts, M4.contracts
  ├── lobby_profile_composer (M6) ──> M2.contracts, M2.service, M4.contracts, M5.contracts
  ├── match_feature_telemetry (M7) ──> M3.contracts, M4.contracts, M5.contracts, M6.contracts
  └── revocation_receipt_guard (M8) ──> M6.contracts
```

所有跨模块依赖仅通过公开门面（`__init__.py`、`contracts.py`、`service.py`）进行，禁止穿透私有引擎文件。

## 2. 持久化表结构（SQLite WAL）

- `player_stat_shards`：持久化经过半开赛季窗口与防未来穿越校验的玩家分片，主键 `shard_id`，建立 `(player_id, season_id, updated_ts DESC)` 索引。
- `season_schema_registry`：记录各赛季 Schema 版本、递增 `revision`（乐观锁 CAS 版本号）、软重置参数、重命名/缩放字典、`schema_digest` 与活跃标记。
- `shard_ttl_states`：持久化分片 TTL 状态机当前状态（`ACTIVE` / `STALE_WARNING` / `EXPIRED` / `EVICTED` / `TOMBSTONED`）、过期时间与宽限期截止点。
- `telemetry_ledger_runs`：保存每次大厅匹配特征合成的台账，含请求数、新鲜合成数、兜底合成数、OOD 隔离数、TTL 驱逐数、兜底率与守恒校验标志。
- `feature_version_revocations`：登记特征版本撤回，含被撤回版本/摘要、替代版本/摘要、`revoked_at` 生效时刻、派发宽限秒数（生效边界 `boundary_ts = revoked_at + dispatch_grace_seconds`）与撤回原因。
- `match_feature_receipts`：大厅组局入口签发的匹配特征回执，单回执绑定单一特征版本（`schema_version` + `schema_digest` + `feature_bundle_digest`），状态机 `PENDING / SENT / SUPERSEDED / REQUEUED`，含 `matched_ts`（队列锚点）、`dispatch_lock_ts`、尝试序号、取代链路与边界裁定标注，建立 `(season_id, schema_digest, status)` 索引。
- `revocation_shard_gate_log`：分片采纳闸门审计日志，记录每个到达分片的 `ADOPTED / QUARANTINED_REVOKED_VERSION / REJECTED_LATE_ARRIVAL` 判定与理由，按 `(shard_id, arrival_ts)` 幂等。
- `player_version_adoptions`：玩家当前已采纳画像记录（`(player_id, season_id)` 主键），`adopted_after_revocation` 标记撤回后采纳的记录，撤回后采纳记录对晚到分片保持粘性不可被顶掉。

## 3. 核心数据契约

### 3.1 赛季特征版本迁移（v1 -> v2）

- 字段重命名：`win_rate_20 -> win_rate_30`、`avg_damage_share -> damage_efficiency`、`objective_participation -> objective_control`、`lane_cs_per_min -> economy_cs_min`、`vision_score_per_min -> vision_index`、`recent_streak_score -> momentum_index`。
- 跨赛季 MMR 软重置：`mmr_after = clamp(anchor + carryover * (mmr_before - anchor), min_mmr, max_mmr)`。
- `schema_digest`：对赛季元数据、字段映射与缩放因子做规范 JSON 序列化后取 SHA-256 前 16 位；任意参数更新都会改变摘要并触发缓存失效。

### 3.2 分片健康状态与守恒关系

- 分片诊断状态枚举：`FRESH`、`STALE_TTL`、`DEGENERATE_CONSTANT`、`OOD_QUARANTINED`、`SEASON_MISMATCH_STALE`。
- 大厅守恒等式：`requested_count == fresh_composed_count + fallback_composed_count + ood_quarantined_count`。
- 原子导出协议：先写入同目录临时文件并执行 `flush()` + `os.fsync()`，再通过 `os.replace()` 原子替换目标路径。

### 3.3 特征版本撤回与匹配特征回执

- 回执单版本约束：一份匹配特征回执只按一个特征版本（`schema_version` + `schema_digest`）出结果，`feature_bundle_digest` 对全部特征包做规范 JSON 序列化取 SHA-256 前 16 位；混入撤回前后特征的批次直接拒绝签发（`MixedFeatureVersionError`）。
- 已发出回执不可变：`SENT` 状态回执冻结，重试返回原回执，补算与取代均不能覆盖；`PENDING` 回执只能经边界裁定被取代（`SUPERSEDED`）或作废（`REQUEUED`），状态迁移以 `WHERE status='PENDING'` 条件更新兜底防并发。
- 分片采纳闸门：被撤回版本分片在 `arrival_ts >= revoked_at` 后到达一律不并入旧版画像（`QUARANTINED_REVOKED_VERSION`）；已存在撤回后采纳记录的玩家，晚到的被撤回版本分片即使 `updated_ts` 更新也被拒绝（`REJECTED_LATE_ARRIVAL`）。
- 生效边界裁定：撤回前已排好未发出邀请的大厅不做整批切换也不照单全发，按 `boundary_ts = revoked_at + dispatch_grace_seconds` 逐厅裁定——`dispatch_lock_ts <= boundary_ts` 的有界放行（`RELEASE_AS_IS`），其余有替代版本的原位重算（`RECOMPOSE_IN_PLACE`，保留 `matched_ts` 队列锚点不重新排队），无替代版本的兜底重新排队（`REQUEUE`）。

## 4. CLI 与 HTTP API 规范

### CLI 子命令（`python3 -m game_match_features.cli`）

- `demo`：运行正常样例全流程并输出结构化 JSON。
- `degraded`：运行降级故障演练（含乐观锁冲突、未来对局穿越、TTL 过期、常量零方差、OOD 外挂、空正样本桶与版本升级缓存失效）。
- `revocation`：运行特征版本撤回演练（回执签发、撤回分片闸门、晚到分片拦截与待发送大厅生效边界裁定）。
- `migrate --player-id <id> --target-season <season>`：执行单玩家跨赛季迁移并输出对齐特征。
- `compose --pad-size <N>`：执行大厅动态拼批合成与一致性验证。
- `telemetry --limit <N>`：输出 SQLite WAL 遥测台账聚合概览与历史记录。

### HTTP API 端点（`python3 -m game_match_features.api`）

- `GET /healthz`：健康检查、WAL 日志模式与当前活跃赛季摘要。
- `GET /routes`：返回全部注册路由清单。
- `GET /api/schemas`：列出已注册赛季 Schema 与当前活跃版本。
- `POST /api/schemas/update`：乐观锁 CAS 更新赛季 Schema（版本号过旧返回 `409 Conflict`）。
- `POST /api/shards/ingest`：接入原始战绩分片并返回窗口/未来穿越审计统计。
- `POST /api/ttl/sweep`：按指定时间戳扫描并推进分片 TTL 驱逐状态。
- `POST /api/lobby/compose`：运行大厅特征合成全链路并返回守恒台账与导出回执（可选 `dispatch_lock_ts` 覆盖派发锁定时刻）。
- `POST /api/revocations/register`：登记特征版本撤回（被撤回/替代版本与摘要、`revoked_at`、派发宽限）。
- `POST /api/revocations/adjudicate`：按生效边界裁定撤回前已排好未发出邀请的大厅（有界放行/原位重算/重新排队）。
- `GET /api/receipts`：查询大厅组局入口签发的匹配特征回执（可按 `lobby_id` 过滤）。
- `GET /api/telemetry/runs` & `GET /api/telemetry/overview`：查询持久化遥测记录与聚合汇总。
- `POST /api/demo/run`：触发 `demo` 或 `degraded` 内置演练。
