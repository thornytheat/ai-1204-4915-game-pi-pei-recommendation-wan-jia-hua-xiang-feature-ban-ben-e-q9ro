> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# game_match_features

游戏匹配推荐玩家画像特征版本演进与兜底服务（Python 3.11 纯标准库后端）。

## 核心能力

围绕对战大厅实时匹配场景，将玩家长短期战绩分片与赛季特征版本元数据，经过赛季窗口边界校验、跨赛季评分与特征映射迁移、TTL 驱逐管理、Welford 数值稳定性及温度校准 OOD 异常检出、多级段位基线兜底与动态拼批一致性合成，输出可直接用于匹配排序的特征包，并生成守恒台账与原子 JSON 导出。

## 模块划分

- `season_shard_reader`：战绩分片加载、半开赛季窗口 `[season_start, season_end)` 校验、防未来对局穿越（`match_ts > decision_ts`）及 SQLite WAL 持久化。
- `rating_ver_bridge`：跨赛季软重置与特征版本 v1/v2 映射迁移、乐观锁 CAS 写入控制及赛季配置变更摘要发布。
- `ttl_eviction_manager`：玩家画像分片 TTL 失效状态机（`ACTIVE -> STALE_WARNING -> EXPIRED -> EVICTED -> TOMBSTONED`）与主动驱逐。
- `stale_stat_detector`：基于 Welford 单遍稳定统计的退化/常量分片检出与温度校准能量分 OOD 异常战绩拦截。
- `tier_baseline_fallback`：冷启动与过期分片多级段位基线兜底（`tier+mode -> tier -> global`）及空正样本桶安全评估指标。
- `lobby_profile_composer`：赛季版本摘要联动缓存失效、动态 Padding 掩码隔离合成（保证 `batch=1` 与拼批推理输出一致）。
- `match_feature_telemetry`：跨模块兼容与兜底率台账落盘、分片守恒校验与原子 JSON 导出。
- `revocation_receipt_guard`：特征版本撤回登记、大厅组局入口单版本匹配特征回执（已发出不可变）、被撤回版本分片采纳闸门与待发送大厅生效边界裁定。

## 快速运行

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行正常演练与降级演练
PYTHONPATH=src python3 -m game_match_features.cli demo
PYTHONPATH=src python3 -m game_match_features.cli degraded

# 运行特征版本撤回演练（回执、分片闸门、生效边界裁定）
PYTHONPATH=src python3 -m game_match_features.cli revocation

# 启动 HTTP API（默认监听 0.0.0.0:8000）
PYTHONPATH=src python3 -m game_match_features.api --host 0.0.0.0 --port 8000
```

## 容器部署

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18215/healthz
```

详细架构与契约规范见 `docs/SPEC.md`。
