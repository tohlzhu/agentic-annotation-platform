# Agentic Data Processing & Annotation Platform

面向自动驾驶数据产线的开源智能体标注平台（试点版）。

**第一次使用？** 从[产品使用手册](docs/user-guide.md)开始。跟着截图在本机启动工作台，查看 5 个合成驾驶片段，完成 2 项人工复核，发布并取回 4 条训练标注。默认演示无需 Docker、GPU 或云账号。

每个 bag 内运行一个有预算上限的多模态 agent：

1. 先看关键帧；
2. 证据不足时调用工具，补取更多帧、LiDAR BEV、车辆信号和轨迹；
3. 输出带证据引用的结构化标注；
4. 经独立评估后，幂等写入数据湖。

整套技术栈全部开源，IDC 与 Azure 同构部署。

*An open-source, agentic auto-annotation platform for autonomous-driving data: Temporal + LangGraph + MCP + Ray on Kubernetes, behind a replaceable OpenAI-compatible model gateway.*

> 本项目验证的是技术可行性，不追求标注准确率。准确率需要用户结合场景、数据和模型自行权衡。

## 文档

| 文档 | 内容 |
|---|---|
| [产品使用手册](docs/user-guide.md) | 本地安装、图解 Demo、自动验收、故障排查和回收 |
| [试点操作手册](docs/pilot.md) | 候选数据、项目角色、业务 API、Airflow 与 Spark 集成、质量评测和升级 |
| [docs/design.md](docs/design.md) | 需求理解、开源选型结论、架构、关键组件设计、PoC 实验计划、参考来源 |
| [docs/poc-report.md](docs/poc-report.md) | PoC 实验结果（两轮 E1–E6，聚合指标）与实施中的发现 |
| [deploy/README.md](deploy/README.md) | 部署手册：Azure 资源、集群组件、模型网关的三种接法、数据准备、IDC 差异 |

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
  AW -->|OpenAI 兼容| GW["模型网关<br/>aap gateway 或 LiteLLM"]
  EV --> GW
  GW --> M["Foundry（Entra ID）<br/>/ vLLM / 其他"]
  IO --> PG[("PostgreSQL 台账")]
  IO --> LAKE[("Iceberg 表")]
```

| 层 | 组件 |
|---|---|
| 持久化编排 | Temporal：三级工作流；重试、去重、暂停／恢复、人工复核等待 |
| Agent 逻辑 | LangGraph：模型与工具节点经 `temporalio-langgraph` 作为 activity 执行 |
| 工具 | MCP 服务：按时间窗随机读取 MCAP |
| 数据处理 | Ray Data on KubeRay |
| 模型接入 | 自带的薄网关 `aap gateway`：别名、Entra、限流、Retry-After、计量、预算闸门；可整体替换为 LiteLLM |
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
  gateway/                                 OpenAI 兼容模型网关与 mock 后端
  llm.py                                   worker 侧模型客户端（只认 MODEL_GATEWAY_BASE_URL）
recipes/scene-event-tagging/               示例 recipe：prompt、输出 schema、工具与预算
deploy/                                    Helm values、Kubernetes 清单、网关配置、部署手册
tests/                                     单元与工作流测试（Temporal 测试环境 + mock 网关）
```

## 浏览器演示

安装 Python 3.12、uv 和 Temporal CLI 后，在仓库根目录运行以下命令。

```bash
uv sync --frozen --python 3.12
uv run --frozen aap demo --root data/first-run --port 8090
```

访问 [本机标注工作台](http://127.0.0.1:8090)，按[创建任务与复核步骤](docs/user-guide.md#create)体验 `driving.jsonl`。也可以在另一个终端运行 `uv run --frozen python examples/demo_cycle.py --budget-pause`，自动验证重复提交、预算恢复、复核、失败重试、交付、反馈和回收。按 Ctrl+C 停止服务。

## 本地快速开始（mock 模型，无云依赖）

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
export AAP_TOOLS_URL=http://127.0.0.1:8002/mcp MODEL_GATEWAY_BASE_URL=http://127.0.0.1:8001/v1

# 平台进程：mock 网关、MCP 工具、worker（默认同时服务 control / agent / eval / io 四个队列）
uv run aap gateway --config deploy/gateway/gateway-mock.yaml --port 8001 &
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

接真实模型时，`MODEL_GATEWAY_BASE_URL` 有两种指法：

- 指向用 [deploy/gateway/gateway.yaml](deploy/gateway/gateway.yaml) 启动的网关；
- 指向任何提供 `annotator-vlm`、`judge-llm` 两个别名的 OpenAI 兼容网关，例如 LiteLLM（见 [deploy/gateway/litellm.yaml](deploy/gateway/litellm.yaml)）。

## 数据集与许可

- 仓库只包含下载与转换脚本，不包含任何数据、转换后的 bag、帧或逐 bag 标注。
- **comma2k19**（MIT）：`aap prep` 直接从公开地址按需读取。
- **A2D2**（CC BY-ND 4.0）：需自行下载。由其派生的 bag、帧和标注受原许可约束，不要公开分发。
- 本项目代码采用 [Apache-2.0](LICENSE) 许可。

## 安全

- Foundry 端点只走 Entra ID（`DefaultAzureCredential` / `AzureCliCredential`），代码中没有 API key 兜底。
- 端点、身份和资源名称都经环境变量或占位符注入。仓库不含任何租户、订阅、密钥或客户信息。
- 网关可选的入站 key（`GATEWAY_API_KEYS`、LiteLLM master key）只经 Secret 或环境变量传递。
