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
  └── match_feature_telemetry (M7) ──> M3.contracts, M4.contracts, M5.contracts, M6.contracts
```

所有跨模块依赖仅通过公开门面（`__init__.py`、`contracts.py`、`service.py`）进行，禁止穿透私有引擎文件。

## 2. 持久化表结构（SQLite WAL）

- `player_stat_shards`：持久化经过半开赛季窗口与防未来穿越校验的玩家分片，主键 `shard_id`，建立 `(player_id, season_id, updated_ts DESC)` 索引。
- `season_schema_registry`：记录各赛季 Schema 版本、递增 `revision`（乐观锁 CAS 版本号）、软重置参数、重命名/缩放字典、`schema_digest` 与活跃标记。
- `shard_ttl_states`：持久化分片 TTL 状态机当前状态（`ACTIVE` / `STALE_WARNING` / `EXPIRED` / `EVICTED` / `TOMBSTONED`）、过期时间与宽限期截止点。
- `telemetry_ledger_runs`：保存每次大厅匹配特征合成的台账，含请求数、新鲜合成数、兜底合成数、OOD 隔离数、TTL 驱逐数、兜底率与守恒校验标志。

## 3. 核心数据契约

### 3.1 赛季特征版本迁移（v1 -> v2）

- 字段重命名：`win_rate_20 -> win_rate_30`、`avg_damage_share -> damage_efficiency`、`objective_participation -> objective_control`、`lane_cs_per_min -> economy_cs_min`、`vision_score_per_min -> vision_index`、`recent_streak_score -> momentum_index`。
- 跨赛季 MMR 软重置：`mmr_after = clamp(anchor + carryover * (mmr_before - anchor), min_mmr, max_mmr)`。
- `schema_digest`：对赛季元数据、字段映射与缩放因子做规范 JSON 序列化后取 SHA-256 前 16 位；任意参数更新都会改变摘要并触发缓存失效。

### 3.2 分片健康状态与守恒关系

- 分片诊断状态枚举：`FRESH`、`STALE_TTL`、`DEGENERATE_CONSTANT`、`OOD_QUARANTINED`、`SEASON_MISMATCH_STALE`。
- 大厅守恒等式：`requested_count == fresh_composed_count + fallback_composed_count + ood_quarantined_count`。
- 原子导出协议：先写入同目录临时文件并执行 `flush()` + `os.fsync()`，再通过 `os.replace()` 原子替换目标路径。

## 4. CLI 与 HTTP API 规范

### CLI 子命令（`python3 -m game_match_features.cli`）

- `demo`：运行正常样例全流程并输出结构化 JSON。
- `degraded`：运行降级故障演练（含乐观锁冲突、未来对局穿越、TTL 过期、常量零方差、OOD 外挂、空正样本桶与版本升级缓存失效）。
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
- `POST /api/lobby/compose`：运行大厅特征合成全链路并返回守恒台账与导出回执。
- `GET /api/telemetry/runs` & `GET /api/telemetry/overview`：查询持久化遥测记录与聚合汇总。
- `POST /api/demo/run`：触发 `demo` 或 `degraded` 内置演练。
