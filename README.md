# Agentic Data Processing & Annotation Platform

面向自动驾驶数据产线的开源智能体标注平台（试点版）。

**第一次使用？** 从[产品使用手册](docs/user-guide.md)开始。跟着截图在本机启动工作台，看 agent 标注 5 个合成驾驶片段，中途给它一条指令、接手其中一个，再发布结果。无需 Docker、GPU 或云账号；没有模型时可用离线模式。

每个 bag 内运行一个有预算上限的多模态 agent：

1. 先看关键帧；
2. 证据不足时调用工具，补取更多帧、LiDAR BEV、车辆信号和轨迹；
3. 输出带证据引用的结构化标注；
4. 经独立评估后，幂等写入数据湖。

工作台实时显示每个片段的进展。人可以随时暂停任务、给 agent 指令，或接手标注。

整套技术栈全部开源，IDC 与 Azure 同构部署。

*An open-source, agentic auto-annotation platform for autonomous-driving data: Temporal + LangGraph + MCP + Ray on Kubernetes, with models served through a LiteLLM proxy and a workbench for human intervention.*

> 本项目验证的是技术可行性，不追求标注准确率。准确率需要用户结合场景、数据和模型自行权衡。

## 文档

| 文档 | 内容 |
|---|---|
| [产品使用手册](docs/user-guide.md) | 本地安装、人机协同演示、自动验收、故障排查和回收 |
| [试点操作手册](docs/pilot.md) | 候选数据、项目角色、业务 API、Airflow 与 Spark 集成、质量评测和升级 |
| [docs/design.md](docs/design.md) | 需求理解、开源选型结论、架构、关键组件设计、PoC 实验计划、参考来源 |
| [docs/poc-report.md](docs/poc-report.md) | PoC 实验结果（两轮 E1–E6，聚合指标）与实施中的发现 |
| [deploy/README.md](deploy/README.md) | 部署手册：Azure 资源、集群组件、接入 LiteLLM、数据准备、IDC 差异 |

## 架构一览

```mermaid
flowchart LR
  CLI["aap submit<br/>或外层调度"] --> TMP["Temporal<br/>Batch → Shard → Bag"]
  TMP --> AW["Agent worker<br/>LangGraph（temporalio-langgraph）"]
  TMP --> EV["Evaluator worker"]
  TMP --> IO["IO worker<br/>分片 / 提交 / 导出"]
  AW -->|MCP| TOOLS["bag-tools<br/>帧 / BEV / 信号 / 轨迹"]
  TOOLS --> BAGS[("MCAP + 索引<br/>对象存储")]
  RAY["Ray Data on KubeRay<br/>数据集 → MCAP"] --> BAGS
  AW -->|OpenAI 兼容| LL["LiteLLM"]
  EV --> LL
  LL --> M["FW-DeepSeek-V4.1-Flash-1214<br/>或其他模型"]
  UI["工作台<br/>进展 / 暂停 / 指令 / 接手"] <--> TMP
  IO --> PG[("PostgreSQL 台账")]
  IO --> LAKE[("Iceberg 表")]
```

| 层 | 组件 |
|---|---|
| 持久化编排 | Temporal：三级工作流；重试、去重、暂停／恢复、人工复核等待 |
| Agent 逻辑 | LangGraph：模型与工具节点经 `temporalio-langgraph` 作为 activity 执行 |
| 工具 | MCP 服务：按时间窗随机读取 MCAP |
| 数据处理 | Ray Data on KubeRay |
| 模型接入 | LiteLLM（OpenAI Chat Completions）：路由、上游认证、限流。计费、批次预算和中断重试由平台负责 |
| 人工介入 | 工作台：进展看板、检查点、暂停、指令、接手、复核 |
| 状态与结果 | PostgreSQL（CloudNativePG）、对象存储、Apache Iceberg |

## 仓库结构

```text
src/aap/
  workflows.py, activities.py, worker.py   Temporal 工作流、activity、worker 入口
  agent/graph.py                           LangGraph 标注图（observe → call_model ⇄ call_tools → finalize）
  tools/                                   MCP bag-tools 服务与客户端
  bag/                                     MCAP 读写与索引
  prep/                                    A2D2、comma2k19 → MCAP 转换（本地进程池或 Ray Data）
  evaluator.py                             独立评估：证据核对、信号规则、抽样 LLM 复评
  results.py                               PostgreSQL 台账与 Iceberg 导出
  llm.py, budget.py                        LiteLLM 客户端（重试、调用日志、计费）与批次预算
  web.py, static/                          业务 API 与工作台
  stub.py                                  离线模型替身（测试和 aap demo --offline）
recipes/scene-event-tagging/               示例 recipe：prompt、输出 schema、工具与预算
deploy/                                    Helm values、Kubernetes 清单、部署手册
tests/                                     单元与工作流测试（Temporal 测试环境 + 模型替身），含模型中断与 worker 被杀
```

## 浏览器演示

安装 Python 3.12、uv 和 Temporal CLI 后，在仓库根目录运行以下命令。

```bash
uv sync --frozen --python 3.12
read -rsp "LiteLLM key: " LITELLM_API_KEY && export LITELLM_API_KEY   # 代理默认在 http://127.0.0.1:4000/v1
uv run --frozen aap demo --root data/first-run --port 8090            # 没有模型时加 --offline
```

访问 [本机标注工作台](http://127.0.0.1:8090)，点 **▶ 人机协同演示**，按[图解步骤](docs/user-guide.md#collab)操作。按 Ctrl+C 停止服务。

另有两个脚本可以自动走完流程：`examples/demo_human.py` 演示指令、接手和发布；`examples/demo_cycle.py --budget-pause` 需要 `--offline`，验证重复提交、预算恢复、失败重试、交付、反馈和回收。

## 本地分组件运行（真实数据集）

需要 Python 3.12、[uv](https://docs.astral.sh/uv/)、Docker 和 [Temporal CLI](https://docs.temporal.io/cli)。

```bash
uv sync
uv run pytest -q

# 依赖服务
temporal server start-dev --headless &
docker run -d --name aap-pg -p 127.0.0.1:55432:5432 -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=aap postgres:17

export AAP_DATA_ROOT=$PWD/data/lake AAP_RECIPES_DIR=$PWD/recipes TEMPORAL_ADDRESS=127.0.0.1:7233
export AAP_PG_DSN=postgresql://postgres@127.0.0.1:55432/aap
export AAP_ICEBERG_CATALOG_URI=postgresql+psycopg://postgres@127.0.0.1:55432/aap
export AAP_TOOLS_URL=http://127.0.0.1:8002/mcp LITELLM_BASE_URL=http://127.0.0.1:4000/v1
read -rsp "LiteLLM key: " LITELLM_API_KEY && export LITELLM_API_KEY

# 平台进程：MCP 工具、worker（默认同时服务 control / agent / eval / io 四个队列）
uv run aap tools --port 8002 &
uv run aap worker &

# 数据：comma2k19 的 3 个片段（按 HTTP Range 读取公开 zip），然后提交批次
uv run aap prep --name demo --comma-chunk 1 --comma-limit 3
uv run aap submit --batch-id demo --manifest manifests/demo.txt --recipe recipes/scene-event-tagging --wait
# 将 submit 输出中的 recipe_version 赋给 RECIPE_VERSION
uv run aap report --batch-id demo --recipe-version "$RECIPE_VERSION"

# 事后复核：逐个接受或拒绝 needs_review 的任务，再重导出批次
uv run aap review --task-id "$TASK_ID" --recipe-version "$RECIPE_VERSION" --revision 1 --accept --note "证据已核实"
uv run aap export --batch-id demo --recipe-version <recipe_version>
```

### 模型配置

| 变量 | 用途 |
|---|---|
| `LITELLM_BASE_URL` | LiteLLM 的 v1 根地址，默认 `http://127.0.0.1:4000/v1` |
| `LITELLM_API_KEY` | LiteLLM 的 key，必填 |
| `AAP_PRICE_PER_MTOK` | 每百万 token 单价（美元）：`输入,缓存输入,输出`。默认 `0.30,0.006,1.20` 是 DeepSeek-V4.1-Flash 的公开价，请按你的实际价格设置 |
| `AAP_MODEL_VERSION`、`AAP_JUDGE_VERSION` | 覆盖配方中的模型名，可选 |

模型名写在配方的 `model_alias` 和 `judge_alias` 中，对应 LiteLLM 的 `model_name`。模型需要支持图像输入、工具调用和 JSON 输出。

## 数据集与许可

- 仓库只包含下载与转换脚本，不包含任何数据、转换后的 bag、帧或逐 bag 标注。
- **comma2k19**（MIT）：`aap prep` 直接从公开地址按需读取。
- **A2D2**（CC BY-ND 4.0）：需自行下载。由其派生的 bag、帧和标注受原许可约束，不要公开分发。
- 本项目代码采用 [Apache-2.0](LICENSE) 许可。

## 安全

- 模型凭据只有 LiteLLM 的 key，经环境变量或 Kubernetes Secret 传入。上游模型的认证由 LiteLLM 负责。
- 对象存储用 Entra ID（Workload Identity），不使用账户密钥。
- 端点、身份和资源名称都经环境变量或占位符注入。仓库不含任何租户、订阅、密钥或客户信息。
