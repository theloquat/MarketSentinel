# MarketSentinel

分布式金融市场状态监控与智能投研平台。系统把多资产行情、宏观和文本资料归一，使用 Kafka 与 Flink 计算日频特征、识别状态并产生预警。浏览器可查看模型、数据质量、研究批注和原始证据。

## 本机启动

需要 macOS 或 Linux、Python 3.12+、Docker Engine 和 Docker Compose 2.24.4+。Docker 建议分配至少 8 GB 内存。首次构建需要访问依赖仓库。

1. 在仓库根目录执行 `mkdir -p data`，把主办方提供的原始 ZIP 放入该目录。
2. 在仓库根目录运行 `./scripts/contest.sh start`。它生成本机凭证、按需构建镜像并启动整套 Compose。
3. 运行 `./scripts/contest.sh credentials` 查看本机登录信息，打开 [MarketSentinel](http://127.0.0.1:18080/lab)。
4. 首次进入「市场全景」点击「一键导入并训练」，使用 2006 至 2022 年可用快照训练分组 HMM。进入「模型与特征」运行年度滚动检验，或在「历史回放」运行 Kafka/Flink 回放。预警附带可追溯的原始行和模型版本。

停止用 `./scripts/contest.sh stop`，它保存 Flink Savepoint。状态和日志使用 `status`、`logs` 子命令。

## 三项任务与代码入口

| 任务 | 代码入口 | 验收点 |
| --- | --- | --- |
| 多源数据接入与存储 | `backend/marketlab/ingest.py`、`storage.py`、`backend/marketlab/sql/` | 原始 ZIP、统一观察、来源和质量 |
| 实时计算与特征 | `services/flink-features/`、`backend/marketlab/modeling.py`、`batching.py` | 日窗口、冻结 HMM/GMM、批流一致性、恢复 |
| 系统与可视化 | `services/gateway/`、`frontend/`、`backend/marketlab/api.py` | 认证、实时状态、预警、监控与证据 |

## API 文档

登录后查看 [Swagger](http://127.0.0.1:18080/docs) 或 [OpenAPI JSON](http://127.0.0.1:18080/openapi.json)。GraphQL 工作台聚合使用 `POST /graphql`，WebSocket 状态和预警推送使用 `/api/lab/events`。

## 开发验证

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-contest.lock
.venv/bin/python -m pytest --cov=backend/marketlab --cov-fail-under=30
npm --prefix frontend ci
npm --prefix frontend test
npm --prefix frontend run build
./scripts/contest.sh build
.venv/bin/python scripts/verify_clean_contest.py
```

官方市场数据截至 2026-04-30，用于历史回放。统计模型训练、历史验证与研究工具均在本地运行。
