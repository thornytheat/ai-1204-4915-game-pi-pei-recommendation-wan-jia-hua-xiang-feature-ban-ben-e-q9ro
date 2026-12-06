# 架构与核心设计 · game_match_features

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 赛季战绩分片读取 (`season_shard_reader`) | 玩家长短期战绩分片加载、半开赛季窗口 `[season_start, season_end)` 校验、防未来对局穿越过滤与 SQLite WAL 持久化 | `src/game_match_features/season_shard_reader/contracts.py` `src/game_match_features/season_shard_reader/window_loader.py` `src/game_match_features/season_shard_reader/service.py` | `tests/test_season_shard_reader.py` |
| 跨赛季评分版本桥接 (`rating_ver_bridge`) | 跨赛季 MMR 软重置与 v1/v2 特征字段重命名缩放、乐观锁 CAS 防陈旧版本覆盖、赛季摘要变更映射缓存失效与 WAL 持久化 | `src/game_match_features/rating_ver_bridge/contracts.py` `src/game_match_features/rating_ver_bridge/schema_migrator.py` `src/game_match_features/rating_ver_bridge/service.py` | `tests/test_rating_ver_bridge.py` |
| 分片 TTL 驱逐状态机 (`ttl_eviction_manager`) | 玩家画像分片 TTL 生命周期状态机（ACTIVE/STALE_WARNING/EXPIRED/EVICTED/TOMBSTONED）、主动驱逐与 WAL 状态表维护 | `src/game_match_features/ttl_eviction_manager/contracts.py` `src/game_match_features/ttl_eviction_manager/eviction_fsm.py` `src/game_match_features/ttl_eviction_manager/service.py` | `tests/test_ttl_eviction_manager.py` |
| 退化战绩与 OOD 检出 (`stale_stat_detector`) | 基于 Welford 单遍稳定统计检出大偏移/常量零方差退化分片，结合温度校准能量分拦截外挂与异常段位 OOD 画像 | `src/game_match_features/stale_stat_detector/contracts.py` `src/game_match_features/stale_stat_detector/welford_ood_guard.py` `src/game_match_features/stale_stat_detector/service.py` | `tests/test_stale_stat_detector.py` |
| 多级段位基线兜底 (`tier_baseline_fallback`) | 面向冷启动与过期/退化分片执行 `TIER_MODE -> TIER -> GLOBAL` 三级基线回填，并提供空正样本桶安全评估指标 | `src/game_match_features/tier_baseline_fallback/contracts.py` `src/game_match_features/tier_baseline_fallback/baseline_resolver.py` `src/game_match_features/tier_baseline_fallback/service.py` | `tests/test_tier_baseline_fallback.py` |
| 大厅画像特征合成 (`lobby_profile_composer`) | 合成大厅匹配推荐玩家特征包，联动赛季版本摘要清空过期缓存，并通过掩码隔离保障 `batch=1` 与动态 Padding 拼批严格一致 | `src/game_match_features/lobby_profile_composer/contracts.py` `src/game_match_features/lobby_profile_composer/batch_composer.py` `src/game_match_features/lobby_profile_composer/service.py` | `tests/test_lobby_profile_composer.py` |
| 特征演进遥测台账 (`match_feature_telemetry`) | 记录跨模块赛季兼容、TTL 降级与兜底率台账，校验分片数量守恒并经 `fsync + os.replace` 执行原子 JSON 导出 | `src/game_match_features/match_feature_telemetry/contracts.py` `src/game_match_features/match_feature_telemetry/ledger_exporter.py` `src/game_match_features/match_feature_telemetry/service.py` | `tests/test_match_feature_telemetry.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 半开赛季窗口 `[season_start, season_end)` 边界判定：包含起点、严格排除终点，防止跨赛季交界对局重复统计或错归 | `src/game_match_features/season_shard_reader/window_loader.py:21` | `tests/test_season_shard_reader.py::TestSeasonShardReader::test_half_open_season_window_boundaries` |
| INV-02 | 乐观锁并发写防陈旧版本覆盖：Schema 更新基于 `WHERE season_id=? AND revision=?` CAS 校验，拒绝过期 `expected_revision` 提交 | `src/game_match_features/rating_ver_bridge/schema_migrator.py:140` | `tests/test_rating_ver_bridge.py::TestRatingVerBridge::test_optimistic_lock_rejects_stale_revision_commit` |
| INV-03 | 数值稳定性与零方差退化：使用 Welford 单遍算法计算均值与方差，避免 `1e5+eps` 大偏移灾难性抵消，并对常量零方差序列安全归零不除零 | `src/game_match_features/stale_stat_detector/welford_ood_guard.py:49` | `tests/test_stale_stat_detector.py::TestStaleStatDetector::test_welford_constant_zero_variance_safe_standardization` |
| INV-04 | 时序未来信息穿越防护：剔除 `match_ts > decision_ts` 的未来对局记录，并将受污染的 MMR/KDA 统计重锚定至最新合法历史对局 | `src/game_match_features/season_shard_reader/window_loader.py:27` | `tests/test_season_shard_reader.py::TestSeasonShardReader::test_future_match_leak_filtered_and_features_reanchored` |
| INV-05 | 稀疏与空正样本桶安全度量：正样本数为 0 时返回有限值 `0.0` 与 `EMPTY_POSITIVE_BUCKET` 状态标记，禁止触发 `ZeroDivisionError` 或 `NaN` | `src/game_match_features/tier_baseline_fallback/baseline_resolver.py:105` | `tests/test_tier_baseline_fallback.py::TestTierBaselineFallback::test_empty_positive_bucket_safe_metrics_no_nan_or_zerodiv` |
| INV-06 | 温度校准 OOD 异常战绩拒识：结合段位先验与性能 z 分数计算温度缩放能量分及校准置信度，将外挂/异常段位画像隔离在匹配队列外 | `src/game_match_features/stale_stat_detector/welford_ood_guard.py:116` | `tests/test_stale_stat_detector.py::TestStaleStatDetector::test_temperature_calibrated_ood_quarantines_anomalous_cheater` |
| INV-07 | 动态拼批与 `batch=1` 推理一致性（Batch Invariance）：掩码隔离 Padding 哨兵槽位，确保单条推理与拼批补齐输出向量与得分严格一致 | `src/game_match_features/lobby_profile_composer/batch_composer.py:97` | `tests/test_lobby_profile_composer.py::TestLobbyProfileComposer::test_batch_one_vs_padded_batch_invariance` |
| INV-08 | 赛季配置变更缓存失效：赛季 Schema 参数或版本更新触发 `schema_digest` 变化时，映射层与合成层缓存同步立即清空，杜绝陈旧特征滞留 | `src/game_match_features/rating_ver_bridge/schema_migrator.py:64`, `src/game_match_features/lobby_profile_composer/batch_composer.py:66` | `tests/test_rating_ver_bridge.py::TestRatingVerBridge::test_schema_update_invalidates_mapping_cache_on_digest_change`, `tests/test_lobby_profile_composer.py::TestLobbyProfileComposer::test_schema_digest_change_invalidates_composer_cache` |
