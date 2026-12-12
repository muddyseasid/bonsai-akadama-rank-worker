# 本地运行

当前项目为 Python 3.11 纯标准库工程（零第三方依赖），当前执行环境不提供 Docker，无需创建 `.venv`，也不要运行 `pip` / `uv install` 或 `docker compose`。

直接运行测试（0 秒启动）：

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

若当前环境已预装 `pytest`，也可直接运行：

```sh
PYTHONPATH=src python3 -m pytest -q
```

请优先使用仓库自带的 CLI 子命令（如 `demo`/`run`、`bench`、`fuzz`/`fault-replay`）进行终端探测、压测与对抗验证；启动服务时直接沿用 README 里的本地命令，去掉 `docker compose exec -T app`。

本轮新增的春季换盆治理链路可直接探测：

```sh
# 配土入口板结拦截 → 发榜/停更裁定（留 basis_digest 与台账记录）
# → 回滚中断恢复 → 恒定 CEC / pH 大偏移六模式一致 → 千方(1000) 延迟与内存上限
PYTHONPATH=src python3 -m bonsai_akadama_rank gate --bench-items 1000 --bench-batches 12

# 对文件台账执行中断回滚恢复（与 serve 共用同一个 --db-path）
PYTHONPATH=src python3 -m bonsai_akadama_rank recover --db-path /tmp/bonsai_ledger.sqlite3
```

HTTP 侧新增 `POST /api/v1/soil/release`（不落账的发榜/停更预裁定）与 `POST /api/v1/soil/recover`（中断回滚对账恢复）；`POST /api/v1/soil/recommend` 的响应新增 `release_decision`（`PUBLISH`/`HALT`、原因码、证据与 `basis_digest`），`HALT` 时不推进修订号与权重，仅持久化裁定依据。
