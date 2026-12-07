# Agentic Data Processing & Annotation Platform：架构设计

> 状态：v0.3。v0.1 已评审通过；v0.2 补充 PoC 实施中的设计差异（§7.7），实验结果见 [poc-report.md](poc-report.md)；v0.3（2026-12-06）按代码审查修订（§7.8）
> 日期：2026-12-04
> 适用场景：自动驾驶多模态数据（rosbag / MCAP）的大规模、智能体驱动的数据处理与自动标注
> 版本号、价格和产品状态均为撰写当日核对的公开信息，可能变化；落地时以锁文件和实测为准。

## 目录

- [0. 摘要](#0-摘要)
- [1. 需求理解](#1-需求理解)
- [2. 设计原则](#2-设计原则)
- [3. 开源选型结论](#3-开源选型结论)
- [4. 架构](#4-架构)
- [5. 关键组件设计](#5-关键组件设计)
- [6. 容量与成本模型](#6-容量与成本模型)
- [7. PoC 实验计划](#7-poc-实验计划)
- [8. 风险与未决事项](#8-风险与未决事项)
- [9. PoC 之后的路线](#9-poc-之后的路线)
- [10. 参考来源](#10-参考来源)

---

## 0. 摘要

**问题本质。** 这不是对话式 agent 平台，而是一个百万级、可持续数天的持久化批处理系统。每个 bag 内部嵌一个**有预算上限**的多模态 agent 循环：

1. 看关键帧；
2. 判断证据是否充分；
3. 不充分就调用工具补证据（更多帧、点云 BEV、车辆信号、轨迹）；
4. 输出带证据引用的结构化标注；
5. 经独立评估后幂等写入数据湖。

**核心选型（全部开源，IDC 与 Azure 同构部署）：**

| 层 | 选型 | 在平台中的职责 |
|---|---|---|
| 可靠业务执行 | **Temporal** | Batch → Shard → Bag 三级工作流；重试、超时、暂停／恢复、人工复核等待、去重 |
| Agent 逻辑 | **LangGraph** + Temporal 官方集成 `temporalio-langgraph` | 单个 bag 内的多轮推理状态机；模型节点和工具节点作为 Temporal activity 执行，崩溃后从事件历史恢复，已完成的步骤不重做 |
| 工具 | **MCP**（Model Context Protocol）服务 | 统一的 bag 证据访问接口；按时间窗随机读取 MCAP，不下载整包 |
| 数据处理 | **Ray Data on KubeRay** | bag 解码、统一转换为 MCAP、建索引（帧／LiDAR 时间戳、车辆信号） |
| 模型接入 | **OpenAI 兼容模型网关**（本项目自带的薄网关，可整体替换为 LiteLLM 等） | 别名路由、Entra 认证、限流、Retry-After、计量、预算闸门 |
| 状态存储 | **PostgreSQL**（CloudNativePG） | Temporal 持久化与可见性、运行台账、结果索引、Iceberg catalog |
| 结果交付 | 对象存储 + **Apache Iceberg** | 按 `(bag_id, recipe_version)` 幂等提交；批量导出 Iceberg 表 |
| 可观测性 | **Langfuse** + OpenTelemetry | 每个 bag 一条 trace；token、工具、证据可回看（PoC 实现了 OpenTelemetry 导出，未部署 Langfuse，见 §5.7） |

调度器只换不加：

- 客户现有的 Airflow／Spark 作为外层集成点保留，不重复建设。
- Volcano／Kueue（GPU 队列）和 Agent Sandbox（代码执行隔离）在设计中预留接口，PoC 不部署。

**PoC 目标：** 用开源自动驾驶数据集，在 Azure 实验环境跑通全链路，证明技术可行性：

- 端到端闭环；
- agent 能自主补充证据；
- 故障恢复不丢不重；
- 吞吐能逼近模型配额；
- 编排层可扩展到百万级（用空跑压测外推）；
- 模型网关可替换。

**标注准确率不是本期目标。**

---

## 1. 需求理解

### 1.1 业务背景

- **客户画像：** 自动驾驶 Tier-1 厂商，全栈自研，现有 K8s、Airflow、Spark、对象存储和数据湖基础设施。
- **路线要求：** 未来在 Azure 上扩建时，与自有 IDC 采用**同一套开源技术路线**，避免绑定某一云厂商的 agent 托管服务。
- **核心诉求：** 把"人工或固定规则的标注流水线"升级为"agent 按需取证、自主推理、可验证交付"的流水线，用于以下工作：
  - corner case 挖掘
  - 场景／事件标签
  - 数据筛选

### 1.2 规模与负载特征

| 维度 | 量级 | 设计含义 |
|---|---|---|
| bag 数量 | 约 100 万／批 | 必须分层扇出（Batch → Shard → Bag），任何单个工作流不能直接持有百万子任务 |
| 单 bag 大小 | 1–3 GB，总计 1–3 PB | agent 不能反复下载整包；预处理建索引，工具按时间窗随机读取 |
| 数据类型 | 多路相机、LiDAR、CAN／IMU、GNSS、定位 | VLM 不能直接读点云和信号；工具负责渲染（BEV 图）或统计（曲线、极值） |
| 每 bag 推理 | 1 到多轮，长尾明显 | 每次模型／工具调用作为 activity 落入事件历史；步数、token、图片数均设预算 |
| 瓶颈 | 模型 TPM、成本、数据读取 | 编排器并发通常不是瓶颈（见 §6）；限流和背压必须全局一致 |
| 交付 | JSON 入湖，可审计 | 结构化输出加 schema 校验；带证据引用；按版本幂等 |

### 1.3 能力需求与设计响应

| 需求 | 设计响应 | 章节 |
|---|---|---|
| 百万级批跑、断点续跑、暂停／恢复 | Temporal 三级工作流；continue-as-new；signal 控制 | §4.3 |
| agent 多轮推理可恢复、可回放 | LangGraph 图经 `temporalio-langgraph` 运行在 BagWorkflow 中，每个模型／工具节点是一个 activity | ADR-2、§5.3 |
| 动态取证 | MCP 工具服务：帧、点云 BEV、信号、轨迹 | §5.2 |
| 模型可替换、未来接客户网关 | OpenAI 兼容契约 + 模型别名；网关可整体替换 | §5.4 |
| 结果可信 | 独立评估器（schema、证据核对、规则、LLM judge），低置信转人工 | §5.5 |
| 幂等交付、版本化重跑 | `(bag_id, recipe_version)` 主键 upsert；Iceberg 批量导出 | §5.6 |
| 监控、调试、成本 | Langfuse trace + 运行台账 + 网关计量 | §5.7 |
| IDC 与 Azure 同构 | 差异只放在存储 URI／凭据、模型网关、身份绑定三处 | §4.5 |

### 1.4 约束

- **开源可自托管：** 许可证需允许商业自托管；避免 SSPL、BSL 这类限制性许可作为核心依赖。
- **模型侧（PoC）：**
  - 使用 Microsoft Foundry 上的 `DeepSeek-V4.1-Flash` 部署（Global Standard，5M TPM／5,000 RPM）。
  - 该资源**禁用 key 认证**，只能用 Entra ID token。
  - 平台代码不得耦合任何一家模型服务的认证方式。
- **数据合规：** 自动驾驶数据含人脸、车牌和地理位置。Global 部署可能跨区域处理数据，生产落地前需做合规评估或脱敏。PoC 只使用公开数据集。

### 1.5 本期非目标

- 不追求标注准确率；准确率取决于场景、数据和模型，由最终用户权衡。
- 不建设完整的 Agent 开发门户和审批流；PoC 用"Git 中的 recipe + 镜像 + 运行台账"表达 agent 版本。
- 不部署 GPU 推理、代码执行沙箱和人工标注工具（CVAT／Label Studio）；只保留接口。

---

## 2. 设计原则

1. **两个控制平面分离。**
   - Agent Control Plane 管"agent 是什么"：recipe、提示词、工具白名单、输出 schema、评估、版本。
   - Data Processing Control Plane 管"对哪些数据、以什么可靠性跑"。
   - 两者通过 `recipe_version`、`workflow_id`、`bag_id` 和证据 URI 连接。
2. **三类状态分离。**
   - 业务任务状态归 Temporal workflow。
   - agent 推理状态归 LangGraph 图状态。PoC 中经官方集成持久化在 Temporal 事件历史里，回退方案是 Postgres checkpointer。
   - 计算资源状态归 K8s／Ray。
   - 三者在逻辑上分开建模，任何一层故障都不需要其他层回滚。
3. **至少一次执行，提交必须幂等。** Temporal activity 是至少一次（at-least-once）语义，所以所有写操作都用确定性键 upsert。
4. **编排状态只传引用。** 图像和点云不进入 Temporal payload 或 checkpoint，只传对象存储 URI。
5. **确定性处理不交给 agent。** 解码、索引、抽帧、渲染由 Ray 或工具完成；只有"需要判断"的部分交给模型。
6. **业务队列与资源队列分离。**
   - Temporal task queue 决定"什么任务该跑"。
   - K8s／Kueue／Ray 决定"在哪跑、用多少资源"。
   - 模型网关决定"以多快的速度调模型"。
7. **用最少组件证明可行性。** PoC 不部署与核心论证无关的组件。

---

## 3. 开源选型结论

### 3.1 选型总表

版本基线为 2026-12-04 从 PyPI／GitHub Releases 核对的最新稳定版；实施时以锁文件为准。

| 层 | 选型 | 许可证 | 版本基线 | 主要备选 | 结论 |
|---|---|---|---|---|---|
| 持久化执行 | Temporal Server + Python SDK `temporalio`；官方 Helm chart | MIT | Server 1.32.2；SDK 1.37.0；chart 1.8.0 | DBOS、Hatchet、Restate（BSL） | 采用 |
| Agent 框架 | LangGraph + `temporalio-langgraph` | MIT | langgraph 1.2.25；temporalio-langgraph 1.0.0（GA，2026-11-17） | Microsoft Agent Framework 1.26、Pydantic AI 2.78 | 采用（MAF 作为同构替换保留，见 ADR-2） |
| 工具协议 | MCP Python SDK `mcp`（Streamable HTTP） | MIT | 2.3.0（协议 2026-07-28，兼容 2025-11-25 客户端） | 自定义 REST | 采用 |
| 分布式数据处理 | Ray／Ray Data + KubeRay | Apache-2.0 | Ray 2.60.1；KubeRay 1.8.0（已进入 CNCF Sandbox，仓库迁至 `kuberay-project`） | Spark（客户现有，用于结构化 ETL） | 采用 |
| bag 格式 | MCAP（`mcap`、`mcap-ros2-support`）；`rosbags` 用于 ROS1／ROS2 转换 | MIT；Apache-2.0 | mcap 1.7.0；mcap-ros2-support 0.7.0；rosbags 0.11.11 | ROS 2 SQLite3 | 采用（统一转换为 MCAP，不依赖 ROS 运行时） |
| 模型网关 | 自带 OpenAI 兼容薄网关 | 本项目 | — | LiteLLM 1.112.1、agentgateway 1.8.1、Agent Router 1.3.0（原 Envoy AI Gateway） | PoC 采用自带网关；生产可替换（ADR-4） |
| 关系存储 | PostgreSQL + CloudNativePG | Apache-2.0 | 实施时取最新稳定版 | 云托管 PostgreSQL | 采用 |
| 结果湖 | Apache Iceberg（PyIceberg，SQL catalog on PostgreSQL） | Apache-2.0 | pyiceberg 0.12.0（仍为 0.x） | Delta Lake、Lance | 采用 |
| 可观测性 | Langfuse（自托管 Helm）+ OpenTelemetry | MIT（`ee/` 目录除外） | Server 4.93.0；Python SDK 5.3.0；chart 2.3.2 | MLflow 3、Arize Phoenix（ELv2） | 采用 |
| 对象存储抽象 | fsspec（`abfss://`、`az://` 由 adlfs 提供，`s3://` 由 s3fs 提供） | BSD-3 | 实施时锁定 | — | 采用 |
| 容器平台 | Kubernetes（Azure 上用 AKS） | Apache-2.0 | AKS 1.35–1.37 可选 | — | 采用 |
| GPU／批资源队列 | Kueue 或 Volcano | Apache-2.0 | Kueue 0.21.0（已移除 v1beta1）；Volcano 1.16.1 | — | 预留，PoC 不部署 |
| 代码执行沙箱 | kubernetes-sigs/agent-sandbox + gVisor／Kata | Apache-2.0 | 1.0.13（API `agents.x-k8s.io/v1beta1`） | E2B 自托管 | 预留，PoC 不部署 |
| 外层调度 | Airflow（客户现有） | Apache-2.0 | — | — | 集成点，PoC 用 CLI 代替 |

### 3.2 关键决策记录

**ADR-1 用 Temporal 做业务可靠执行，而不是 Airflow／Kafka／仅 Ray。**

- **Airflow** 适合批次级 DAG，不适合"每个 bag 一个有状态任务"。动态映射默认上限 1,024，任务粒度太粗。
- **Kafka + 自建状态机** 要自己实现重试、超时、人工等待和去重，且难以回放。
- **Ray** 擅长计算，但不是持久化工作流引擎：driver 故障后的业务状态需要自建。
- **Temporal** 原生提供以下能力，与需求逐项匹配：
  - 事件历史与回放；
  - activity 重试和心跳；
  - signal／query；
  - child workflow；
  - continue-as-new；
  - workflow ID 去重。
- **代价：**
  - 需要运维 Temporal 集群。
  - 单个 workflow 的事件历史有上限（51,200 个事件或 50 MB），因此必须分层设计（§4.3）。
  - 投递语义是至少一次，提交必须幂等。

**ADR-2 用 LangGraph 写 agent 循环，经 Temporal 官方集成执行。**

- LangGraph 的显式状态图适合"观察 → 取证 → 判断 → 提交"这类有边界的循环。
- `temporalio-langgraph` 1.0.0（2026-11-17 GA）把 LangGraph 图直接运行在 Temporal workflow 中：
  - 每个节点必须声明 `execute_in`：
    - `"activity"`：有副作用的节点，如模型调用、工具调用；
    - `"workflow"`：确定性的路由和预算判断节点。
  - activity 节点用 Temporal 的超时和 `RetryPolicy`；LangGraph 自带的 retry_policy 会被拒绝。
  - 官方说明在此模式下不需要 PostgreSQL 或 Redis checkpointer，持久化由 Temporal 事件历史提供。
- **效果：**
  - 每次模型调用、工具调用都是一条带结果的 activity 事件。worker 崩溃后，workflow 回放到断点，已完成的步骤不重做。
  - 一个 bag 的业务步骤和推理步骤都能在 Temporal UI 中逐步查看。
- **代价与约束：**
  - 每个 bag 的 workflow 历史随步数增长：6 轮约 100 个事件，加上数百 KB 消息文本，远低于 51,200 事件／50 MB 的上限。
  - 图状态只放文本和 URI。图像字节不进入 payload（单 payload 上限 2 MB，超过 512 KB 告警）。
  - 该集成发布不足一个月。PoC 用故障注入实验（E3）专门验证；若出现阻塞问题，回退为"整图在单个 activity 内运行 + `langgraph-checkpoint-postgres`（`durability="sync"`，`thread_id` = workflow ID）"，图代码不变。
- **不选 Microsoft Agent Framework 作为本期主框架：**
  - MAF 1.26 的 workflow checkpoint 没有内置 PostgreSQL 存储；
  - 其 Temporal 集成仍为 0.0.1 Alpha；
  - MAF 的原生持久化路线依赖 Azure Durable Task Scheduler，不满足 IDC 同构。
  - MAF 适合作为 Azure 侧的同构替换路线保留。

**ADR-3 工具统一走 MCP，证据按引用传递。**

- 工具服务把 bag 访问封装成少量粗粒度工具（§5.2），agent 只拿到当次需要的切片。
- 工具返回的帧、BEV 图写入对象存储并返回 URI。agent runtime 构造模型消息时再按需内联。这样事件历史和 trace 中只保存引用。
- 同一套 MCP 工具后续可直接挂到其他 agent 框架或 IDE 类客户端，复用性好。

**ADR-4 模型接入只依赖 OpenAI Chat Completions 契约和模型别名。**

- agent 代码只认 `MODEL_GATEWAY_BASE_URL` 和 `annotator-vlm`、`judge-llm` 这样的别名，不感知背后是 Foundry、LiteLLM 还是自托管 vLLM。
- **PoC 自带薄网关，原因：**
  - Foundry 禁用 key，需要统一换取 Entra token（包括跨租户场景）；
  - 需要一个全局限流和预算闸门来保护实验预算。
- **替换为客户 LiteLLM 时：** 只改 base URL、凭据和别名映射，agent 代码不变（§5.4）。PoC 中安排一次实测替换。
- **可替换的开源网关（已核对文档）：**

  | 网关 | 对接 Azure 的方式 |
  |---|---|
  | LiteLLM | `azure/` provider 支持 `enable_azure_ad_token_refresh`，即 DefaultAzureCredential／Workload Identity。实测该 DeepSeek 部署能在经典 deployments 路径上应答，因此 LiteLLM 可以直接接入 |
  | agentgateway（Linux Foundation，Apache-2.0） | 文档说明支持 Foundry 的托管身份认证 |
  | Agent Router（原 Envoy AI Gateway） | 支持 Entra 短期 token |

- **LiteLLM 供应链风险：** 2026 年发生过两次供应链投毒：
  - 3 月：PyPI 1.82.7／1.82.8。
  - 10 月：1.107.0，且 Docker Hub／GHCR 上的 `latest` 等镜像标签同时中招。恶意代码在任何 Python 进程启动时执行，用于窃取云和 K8s 凭据。
  - 客户自管 LiteLLM 时须做到：
    - 按镜像摘要固定版本，禁用 `latest`；
    - 用 cosign 验签（自 v1.111.0-dev.3 起提供）；
    - 网关进程只持有最小权限身份。

**ADR-5 统一转换为 MCAP，预处理用 Ray Data。**

- 原始数据格式多样（ROS1 bag、ROS2 SQLite3、各数据集私有格式）。预处理统一转换为 MCAP（带 chunk 索引，可按时间窗读取），并产出以下文件：
  - manifest
  - topic 索引
  - 帧／LiDAR 时间戳索引
  - 信号摘要
- Ray Data 负责大规模并行转换。这是确定性 CPU／IO 工作，不经过 Temporal 的逐 bag 工作流。PoC 中数据准备作为独立的 RayJob 批次先行运行，产出 manifest 后再提交标注批次（§5.1）。
- Spark 继续负责客户已有的结构化 ETL 和结果分析，与 Ray 互不替代。

**ADR-6 PostgreSQL 一库多用，PoC 用 CloudNativePG。**

- 以下组件都基于 PostgreSQL：
  - Temporal 持久化与可见性（visibility）；
  - 运行台账和结果索引；
  - Iceberg SQL catalog；
  - Langfuse 元数据；
  - ADR-2 回退方案中的 LangGraph checkpointer。
- PoC 共用一个 CloudNativePG 集群，按数据库隔离。
- Temporal 官方 Helm chart 不带数据库子 chart，正好由 CloudNativePG 提供。
- 生产环境建议拆分 Temporal 专用集群，或改用 Cassandra。Temporal 的 `numHistoryShards` 只能在建集群时设定，生产需按目标吞吐预先规划。

**ADR-7 评估器独立于标注 agent。**

- 标注 agent 的自报置信度不可靠。评估器作为独立 activity，可使用不同的模型别名和提示词，逐层执行：
  1. schema 校验；
  2. 证据存在性核对（引用的帧必须真实被工具取回过）；
  3. 信号一致性规则；
  4. 抽样 LLM judge。
- 结论分为三种：接受、带反馈重试一次、转人工复核。

**ADR-8 可观测性用 Langfuse + OpenTelemetry。**

- Langfuse 可自托管，原生支持 OpenTelemetry 和 LangGraph 集成，提供 trace、评分和数据集实验；多模态内容外置到对象存储。
- **部署约束（已核对）：**
  - Helm chart v2 属于社区维护，依赖 cert-manager 和 ClickHouse operator。
  - OTLP 只支持 HTTP，不支持 gRPC。
  - Azure Blob 只文档化了账户密钥认证，与"存储禁用共享密钥"的安全基线冲突。PoC 中 Langfuse 改用 chart 自带的 S3 兼容存储（SeaweedFS），这与 IDC 的 S3 路线一致。
- 全量运行台账（状态、步数、token、成本、工具、评估结论）写入 PostgreSQL 并导出到湖中；完整内容 trace 按比例抽样。

### 3.3 推迟或不选的组件

| 组件 | 处理 | 理由 |
|---|---|---|
| Volcano／Kueue | 推迟 | PoC 无 GPU 工作负载；接入点是 Ray 的 GPU worker 和自托管 VLM |
| Agent Sandbox（gVisor／Kata） | 推迟 | PoC 的工具都是受控的只读服务，不让模型执行任意代码。后续增加 `run_python` 类工具时再接入 |
| Kafka | 不选 | Temporal 已承担任务分发与可靠执行；客户已有 Kafka 时可作为事件出口 |
| Redis | 平台不使用 | 网关在 PoC 中单副本运行，用进程内限流；多副本时再引入共享限流存储。Langfuse chart 自带的 Valkey 仅供 Langfuse 内部使用 |
| CVAT／Label Studio、FiftyOne | 推迟 | 人工复核以 Temporal signal 和 CLI 表达，后续可对接 |
| Keycloak、SPIFFE、OPA | 推迟 | PoC 用 K8s ServiceAccount、Workload Identity 和 NetworkPolicy 保证最小权限 |

---

## 4. 架构

### 4.1 逻辑架构

```mermaid
flowchart LR
  subgraph ACP["Agent Control Plane"]
    REC["Recipe 仓库<br/>prompt / tools / schema / budget<br/>Git + OCI 镜像"]
    GOLD["Golden set 与回归评估"]
    LF["Langfuse<br/>trace / score"]
  end

  subgraph DCP["Data Processing Control Plane"]
    EXT["外层调度<br/>Airflow / CLI"]
    TMP["Temporal<br/>Batch → Shard → Bag"]
  end

  subgraph DATA["Data Plane"]
    RAW[("对象存储<br/>原始 bag")]
    RAY["Ray Data on KubeRay<br/>解码 / MCAP / 索引"]
    IDX[("MCAP + 索引")]
    RES[("结果对象 + 运行台账")]
    LAKE[("Iceberg 表")]
  end

  subgraph RT["Agent Runtime（Temporal workers）"]
    AW["Agent Worker<br/>LangGraph 图 via temporalio-langgraph"]
    EV["Evaluator Worker"]
    TOOLS["MCP bag-tools"]
  end

  GW["Model Gateway<br/>OpenAI 兼容 + 别名"]
  M1["Foundry 模型<br/>Entra ID"]
  M2["客户 LiteLLM / vLLM"]

  EXT -->|start batch| TMP
  TMP -->|RayJob| RAY
  RAW --> RAY --> IDX
  TMP -->|workflow / activity 任务| AW
  TMP -->|activity 任务| EV
  AW -->|MCP| TOOLS
  TOOLS --> IDX
  AW -->|chat.completions| GW
  EV -->|chat.completions| GW
  GW --> M1
  GW -.可替换.-> M2
  TMP -->|commit| RES --> LAKE
  REC -.recipe_version.-> TMP
  AW -.OTel.-> LF
  EV -.OTel.-> LF
  GOLD -.回归.-> TMP
```

### 4.2 单个 bag 的执行时序

```mermaid
sequenceDiagram
  autonumber
  participant SW as ShardWorkflow
  participant BW as BagWorkflow（LangGraph 图）
  participant AW as Agent activities
  participant T as MCP bag-tools
  participant G as Model Gateway
  participant EV as Evaluator activity
  participant DB as PostgreSQL / 对象存储

  SW->>BW: start child（workflow_id = bag/{recipe_version}/{bag_id}）
  BW->>AW: observe 节点（activity）
  AW->>T: get_bag_overview + 初始关键帧
  T-->>AW: 摘要 + 帧 URI
  loop 直到提交或预算用尽（预算判断为 workflow 节点）
    BW->>AW: call_model 节点（activity）
    AW->>G: chat.completions（URI 解析为图像 + tools）
    G-->>AW: tool_calls 或 submit_annotation
    BW->>AW: call_tools 节点（activity）
    AW->>T: get_frames / get_lidar_bev / get_vehicle_signals ...
    T-->>AW: 证据 URI + 摘要
    Note over BW: 每个 activity 的结果写入事件历史；<br/>worker 崩溃后回放，已完成步骤不重做
  end
  BW->>EV: evaluate（activity）
  EV->>G: 抽样 LLM judge
  EV-->>BW: ACCEPT / RETRY / REVIEW
  alt REVIEW
    BW-->>BW: 等待 signal review_decision（带超时；默认不等待）<br/>超时记为 needs_review，事后复核
  end
  BW->>DB: commit_result（activity，主键 upsert，幂等）
  BW-->>SW: 完成
```

### 4.3 Temporal 工作流层级与幂等

| 工作流 | 输入 | 职责 | 规模控制 |
|---|---|---|---|
| `BatchWorkflow` | batch_id、manifest URI、recipe 引用 | 切分 shard；按窗口启动 ShardWorkflow；暂停／恢复 signal（预算耗尽时自动暂停）；进度 query；收尾导出 | 每处理 K 个 shard 后 continue-as-new |
| `ShardWorkflow` | shard manifest URI（约 500 个 bag） | 以滑动窗口 W 启动 BagWorkflow | 单个 shard 的历史约数千事件，远低于 51,200 的上限 |
| `BagWorkflow` | bag_id、recipe 引用 | 运行 LangGraph 图（模型／工具节点为 activity）→ `evaluate` → （可选）等待复核 → `commit_result` | 每个 bag 约 100 个事件（6 轮） |

**幂等与去重：**

- **workflow ID：** `bag/{recipe_version}/{bag_id}`。重复投递同一个 bag 时，Temporal 拒绝启动重复的工作流。用新 recipe 版本重跑会得到新 ID，不覆盖旧结果。
- **提交：** 结果表主键为 `(bag_id, recipe_version)`。对象存储路径确定为 `results/{recipe_version}/{bag_id}.json`。activity 重试只会写入相同内容。
- **导出：** Iceberg 按 batch 覆盖写入对应分区，重复导出结果一致。

**任务队列按资源特性拆分：**

| 队列 | 用途 | 并发约束 |
|---|---|---|
| `control` | 运行 Batch、Shard 工作流（只编排，不执行 activity） | — |
| `agent` | 运行 agent 循环 | 由模型 TPM 约束 |
| `eval` | 运行评估器 | — |
| `io` | 提交与导出 | — |

每个 worker 用 `max_concurrent_activities` 控制在途量，模型网关做全局限流兜底。

**控制面操作：**

| 操作 | 实现方式 |
|---|---|
| 暂停、恢复 | 向 `BatchWorkflow` 发 signal（`aap pause`／`aap resume`）；网关预算耗尽时批次自动暂停，在网关侧调整预算后恢复 |
| 查看进度 | `query`，或在 Temporal 可见性中按搜索属性查询 |
| 处理人工复核 | `aap review`：等待中的 `BagWorkflow` 收到 signal；已提交为 needs_review 的结果直接更新台账，之后用 `aap export` 重新导出批次 |

### 4.4 三类状态与存储

| 状态 | 所有者 | 存储 | 示例 |
|---|---|---|---|
| 业务任务状态 | Temporal | PostgreSQL（temporal、temporal_visibility） | PENDING → RUNNING → REVIEW → COMPLETED／FAILED |
| agent 推理状态 | LangGraph 图状态 | Temporal 事件历史（经 temporalio-langgraph）；回退方案为 PostgreSQL checkpoints | 轮次、消息、已取证据 URI、剩余预算 |
| 计算执行状态 | K8s／KubeRay | etcd／Ray GCS | RayJob、Pod、节点 |
| 结果与台账 | 平台 | PostgreSQL（results、runs）+ 对象存储 + Iceberg | 标注 JSON、证据清单、token、成本、评估结论 |

**对象存储布局：**

```text
raw/{dataset}/...                       原始数据（只读）
bags/{bag_id}.mcap                      统一格式
index/{bag_id}/manifest.json            时长、topic、相机、坐标系
index/{bag_id}/frames.parquet           各相机帧时间戳与尺寸
index/{bag_id}/lidar.parquet            LiDAR 帧时间戳
index/{bag_id}/signals.parquet          车辆信号（降采样）
derived/{bag_id}/...                    工具生成的帧、BEV 图（可再生成）
results/{recipe_version}/{bag_id}.json  幂等结果对象
lake/                                   Iceberg warehouse
```

### 4.5 部署架构：IDC 与 Azure 同构

```mermaid
flowchart TB
  subgraph COMMON["相同部分：Helm chart / 容器镜像 / 代码"]
    direction LR
    C1["Temporal"]
    C2["CloudNativePG"]
    C3["KubeRay + Ray"]
    C4["Langfuse"]
    C5["Agent / Eval Worker"]
    C6["MCP bag-tools"]
    C7["Model Gateway 或 LiteLLM"]
  end

  subgraph IDC["客户 IDC"]
    I1["自建 Kubernetes"]
    I2["S3 兼容存储<br/>Ceph RGW / MinIO"]
    I3["自托管 VLM<br/>vLLM / SGLang + Volcano/Kueue"]
    I4["Harbor 镜像仓库"]
    I5["OIDC / Secret 管理"]
  end

  subgraph AZ["Azure"]
    A1["AKS"]
    A2["Blob Storage / ADLS Gen2<br/>仅 Entra 认证"]
    A3["Foundry 模型<br/>经网关，Entra ID"]
    A4["Azure Container Registry"]
    A5["Workload Identity"]
  end

  COMMON --> IDC
  COMMON --> AZ
```

**IDC 与 Azure 的差异限定在三处，均为配置：**

1. **存储：**
   - URI 前缀：IDC 用 `s3://`，Azure 用 `abfss://`（PyIceberg 0.12 不识别 `az://`，见 §5.6）。
   - 凭据提供方：IDC 用 S3 凭据，Azure 用 Workload Identity。
   - 代码通过 fsspec 统一访问。
2. **模型：**
   - 网关的南向后端：Azure 是 Foundry（Entra），IDC 是 vLLM 或客户的 LiteLLM。
   - 别名不变。
3. **身份：** ServiceAccount 与云身份的绑定方式。

**托管服务替换路线（可选）：** 不改变上层代码的前提下，以下组件可按需换成托管服务：

| 自托管组件 | 托管替换 |
|---|---|
| CloudNativePG | Azure Database for PostgreSQL |
| 自管 Temporal | Temporal Cloud |
| 自带网关 | APIM AI Gateway |
| Langfuse | Azure Monitor／Foundry Observability |

### 4.6 PoC 部署拓扑（Azure 实验环境）

```mermaid
flowchart LR
  DEV["开发机<br/>kubectl / port-forward"] -->|"API Server<br/>授权 IP 白名单"| AKS

  subgraph AKS["AKS（OIDC issuer + Workload Identity，Cilium NetworkPolicy）"]
    subgraph SYS["system 节点池：1 × 4 vCPU"]
      OP["CNPG / KubeRay / ClickHouse operator<br/>cert-manager、CoreDNS 等"]
    end
    subgraph PLT["platform 节点池：1 × 8 vCPU"]
      PG[("PostgreSQL<br/>CNPG")]
      TS["Temporal"]
      LFS["Langfuse<br/>+ ClickHouse + Valkey + SeaweedFS"]
      GWP["Model Gateway"]
    end
    subgraph WRK["work 节点池：0–3 × 8 vCPU（Spot，可缩到 0）"]
      RW["Ray workers"]
      AWK["Agent / Eval workers"]
      TL["MCP bag-tools"]
    end
  end

  AKS -->|"Workload Identity<br/>Storage Blob Data 角色"| ST[("Storage Account<br/>禁用共享密钥")]
  GWP -->|"联合身份凭据<br/>Entra token，仅推理角色"| FDY["Foundry<br/>DeepSeek-V4.1-Flash"]
  AKS --> ACR["ACR"]
```

**节点池与服务暴露：**

- 有状态组件（PostgreSQL、Temporal、Langfuse）放在常规节点池。
- 无状态 worker 放在 Spot 节点池。Spot 回收本身就是一种真实的故障注入。
- Temporal UI、Langfuse UI 只通过 `kubectl port-forward` 访问，不暴露公网。

**跨租户身份：** PoC 的实验订阅与 Foundry 资源位于不同 Entra 租户，AKS 托管身份无法直接取得 Foundry token。推荐按 Microsoft Learn 的跨租户 Workload Identity 做法（需批准，见 §7.6）：

1. 在 Foundry 所在租户新建一个独立资源组，并在其中创建用户分配托管身份（user-assigned managed identity）。
2. 为它配置联合身份凭据（federated identity credential），信任 AKS OIDC issuer，subject 为网关的 ServiceAccount。
3. 为该身份授予 Foundry 资源上的仅推理角色（Cognitive Services OpenAI User）。
4. 网关 Pod 通过 Workload Identity 取 token，并设置 `AZURE_TENANT_ID` 为 Foundry 所在租户，全程无密钥。
5. 实验结束后删除身份、角色分配和该资源组。

用 app registration 代替托管身份也可行，但托管身份是 Azure 资源，打标签和清理更直接。

**回退方案：** 网关运行在开发机上，使用现有的 CLI 登录，经隧道暴露给集群。不新增身份，但不代表生产路线。

---

## 5. 关键组件设计

### 5.1 数据准备（Ray Data）

**流程：**

1. **输入：** 数据集原始文件（相机图像、LiDAR、CAN／IMU、定位），按片段（clip）组织。
2. **转换：** Ray Data 按片段并行：
   - 写入一个 MCAP 文件；
   - 生成 `manifest.json`、`frames.parquet`（各相机帧时间戳与尺寸）、`lidar.parquet`（LiDAR 帧时间戳）和 `signals.parquet`；
   - 不预生成缩略图：工具按索引定位帧，首次请求时渲染（长边 ≤ 800 px，实测单图约 233 image tokens，见 §6）并缓存到 `derived/`。
3. **调度：** 作为独立的数据准备批次运行（KubeRay RayJob，[deploy/k8s/rayjob-prep.yaml](../deploy/k8s/rayjob-prep.yaml)），完成后再提交标注批次。由 `BatchWorkflow` 提交并等待 RayJob 未实现。
4. **规模化要点：**
   - 每个 bag 只读一次；
   - 输出按 bag 分区；
   - 失败的分片可重跑；
   - 预处理吞吐与 agent 吞吐解耦。

### 5.2 工具服务（MCP bag-tools）

| 工具 | 输入 | 输出 | 说明 |
|---|---|---|---|
| `get_bag_overview` | bag_id | 时长、相机列表、信号摘要（速度／加速度极值、急刹候选时刻） | 首轮上下文 |
| `get_frames` | bag_id、camera、时间窗、max_frames、max_side | 帧 URI 列表、实际时间戳 | 按时间窗从 MCAP 随机读取（按 timestamps 列表取帧未实现） |
| `get_lidar_bev` | bag_id、timestamp、range_m | BEV 图 URI、点数统计 | 把点云渲染成俯视图，供 VLM 阅读 |
| `get_vehicle_signals` | bag_id、signals、start、end | 降采样序列 + 统计 | 速度、加速度、横摆角速度、转向、制动 |
| `get_ego_trajectory` | bag_id、start、end | 轨迹点 + 行驶距离／转角 | 判断转弯、变道、停车 |

**设计要点：**

- 工具对 bag 只读，只写可再生成的 `derived/` 缓存；按 bag 鉴权未实现，PoC 只用 NetworkPolicy 限制调用方（§5.8）。
- manifest 和工具 schema 在进程内缓存，重建索引或修改工具后需重启 tools 与 agent worker。
- 可用传感器以 manifest 为准（例如 comma2k19 片段没有 LiDAR）。请求不存在的模态时，工具返回明确的不可用错误，不返回空结果。
- 返回值中的图像只给 URI，由 agent runtime 决定是否内联给模型，以及内联多少张。
- 每次调用都记入台账的 `tool_log`（工具、成败、耗时、阶段），并生成一个 trace span；评估器只认可实际附给模型的证据。

### 5.3 标注 Agent（LangGraph）

**Recipe（agent 定义，Git 管理，`recipe_version` = 语义版本 + 内容哈希）：**

```yaml
name: scene-event-tagging
version: 0.1.1
model_alias: annotator-vlm
judge_alias: judge-llm
tools: [get_bag_overview, get_frames, get_lidar_bev, get_vehicle_signals, get_ego_trajectory]
budget: {max_steps: 6, max_images: 24, max_input_tokens: 80000}
output_schema: schema.json
acceptance: {min_confidence: 0.6, judge_sample_rate: 0.2}
rules:   # L2 规则，按时间段声明的 type 选取
  pad_s: 1.0
  events: {start: {signal: speed_mps, min_le: 0.5, delta_ge: 1.0}, ...}
```

输出 schema 由 recipe 自定，平台只依赖以下约定（[src/aap/recipes.py](../src/aap/recipes.py)）：带 `evidence` 列表的对象是一条声明，引用格式为 `{source: frame|bev|signal, t_s, camera, end_s}`；带数值 `confidence` 的声明参与 `min_confidence` 判定；带 `start_s`／`end_s` 的对象须落在 bag 时长内，其 `type` 决定适用的 L2 规则。

**状态图：**

```mermaid
stateDiagram-v2
  [*] --> observe: overview + 初始关键帧
  observe --> reason
  reason --> act: tool_calls
  act --> reason: 证据 URI + 摘要
  reason --> finalize: submit_annotation
  reason --> finalize: 预算用尽（强制提交）
  finalize --> repair: schema 不合法（最多 1 次）
  repair --> finalize
  finalize --> [*]
```

**节点与执行位置（temporalio-langgraph 要求每个节点显式声明 `execute_in`）：**

| 节点 | `execute_in` | 内容 | 重试 |
|---|---|---|---|
| `observe` | activity | 调 MCP：bag 概览 + 初始关键帧 URI | Temporal RetryPolicy |
| `call_model` | activity | 把证据 URI 解析为图像，调网关 | Temporal RetryPolicy；预算耗尽、400 类错误设为不可重试 |
| `call_tools` | activity | 执行模型请求的 MCP 工具 | Temporal RetryPolicy |
| `route`、`finalize` | workflow | 预算判断、schema 校验、分支选择；纯确定性逻辑 | 不需要 |

重试策略通过节点 metadata 配置为 Temporal RetryPolicy；LangGraph 自带的 `retry_policy` 在该集成中不可用。

**输出（示例字段）：**

- 场景属性：天气、光照、道路类型
- 事件列表：类型、起止时间、参与者
- `corner_case` 标记与理由
- 每项结论的置信度
- `evidence`：相机+时间戳、信号时间窗、BEV 时间戳

**状态与预算：**

- 图状态（即 activity 的输入／输出 payload，会写入 Temporal 事件历史）中只保存消息文本和证据 URI，不保存图像字节。单个 payload 目标小于 512 KB（Temporal 警告阈值），硬上限 2 MB。
- 预算在图内执行，不依赖模型自觉停止。

### 5.4 模型网关接口（可替换设计）

**目标：** agent 和评估器与"谁提供模型、如何认证"彻底解耦。PoC 用 Foundry 上的 DeepSeek；之后切到客户 LiteLLM 或自托管 vLLM 时，不改平台代码。

```mermaid
flowchart LR
  subgraph Client["平台代码（不变）"]
    A["Agent / Evaluator<br/>OpenAI SDK"]
  end
  A -->|"POST /v1/chat/completions<br/>model = annotator-vlm"| GW
  subgraph GW["Model Gateway（可整体替换）"]
    R["别名路由"] --> L["限流<br/>TPM / RPM / 并发"] --> B["预算闸门"] --> Rt["重试<br/>Retry-After + 退避"]
    M["计量与 OTel"]
  end
  Rt -->|"Entra token<br/>DefaultAzureCredential"| F["Foundry /openai/v1"]
  Rt -.-> V["vLLM / SGLang"]
  Rt -.-> LL["客户 LiteLLM"]
```

**北向契约（平台依赖的全部内容）：**

- **端点：**
  - `POST {MODEL_GATEWAY_BASE_URL}/chat/completions`，OpenAI Chat Completions 格式；
  - `GET /models`。
- **使用的特性：**
  - `messages`：含 `image_url`，图像用 data URI；
  - `tools` 和 `tool_choice`；
  - `response_format`：`json_object`；
  - `max_tokens`；
  - 响应中的 `usage`。
- **配置：**
  - `model` 字段只填别名：`annotator-vlm`、`judge-llm`。
  - 认证：`MODEL_GATEWAY_API_KEY`，可选。PoC 集群内由 NetworkPolicy 限制来源；接 LiteLLM 时填其 virtual key（从 Secret 注入）。
- **可选头：** `x-aap-run-id`，用于归因。不支持该头的网关会忽略，不影响功能。
- **计量：** 平台的权威成本台账来自响应中的 `usage`，不依赖网关自带计量。

**南向后端（网关配置，示意）：**

```yaml
aliases:
  annotator-vlm:
    backend: azure_foundry            # 或 openai_compatible：同一代码路径，标签只说明上游，认证方式由 auth 决定
    base_url: ${FOUNDRY_ENDPOINT}/openai/v1/
    model: ${FOUNDRY_DEPLOYMENT}
    auth: entra                       # DefaultAzureCredential, scope https://cognitiveservices.azure.com/.default
    limits: {tpm: 4500000, rpm: 4500, max_concurrency: 256}
    price_per_mtok: {input: 0.30, cached_input: 0.006, output: 1.20}
budget_usd: ${MODEL_BUDGET_USD}
```

**行为：**

- **限流：** token 感知的令牌桶，按估算的 prompt token 预扣，收到实际 `usage` 后校正；另有并发上限。
- **429／5xx 处理：**
  - 优先遵守 `Retry-After`（以及 `retry-after-ms`）；
  - 否则用带抖动的指数退避，最多额外重试 3 次；
  - 连接失败（请求未送达）同样重试；上游超时返回 504，网关不重发，因为上游可能已接受并计费。call_model activity 按 RetryPolicy 重试时，这次费用不在 `usage` 中，台账无法计入。
- **超时：** 网关上游超时 180 s；平台客户端超时 225 s，留出在网关排队的时间；call_model activity 超时 4 分钟。
- **预算闸门：** 每个请求先按估算的最大成本（估算 prompt token + `max_tokens`）预占预算，收到 `usage` 后按实际成本结算；已花费加在途预占将超过上限时返回 402。worker 将其转为 `BudgetExhausted`：该任务不计入 shard 的失败数、放回队列，所在 shard 和批次自动暂停，避免"静默烧钱"。台账中该任务暂记为 `failed`（错误类型 `BudgetExhausted`），恢复后从头重跑并覆盖这条记录；中断前已完成的模型调用会重做，这部分花费计入网关、不计入台账（E4 中约占 4%）。在网关侧调高 `MODEL_BUDGET_USD` 并重启网关（已花费额由 `GATEWAY_STATE_FILE` 保留）后，用 `aap resume` 恢复批次。
- **可观测：**
  - 每次请求一个 OTel span，带 `gen_ai.*` 属性；
  - Prometheus 指标：tokens、延迟、429 次数、预算余额。

**替换为 LiteLLM 的步骤：**

1. 在 LiteLLM 中配置同名别名（`model_list`）。后端可以是客户自托管模型，也可以是 Azure：用 `azure/<deployment>` provider，并设置 `enable_azure_ad_token_refresh: true`，由 DefaultAzureCredential 取 Entra token，无需 key。PoC 已实测 Foundry 资源的 deployments 路径（`/openai/deployments/{name}/chat/completions`）可用。
2. 将平台的 `MODEL_GATEWAY_BASE_URL` 指向 LiteLLM，`MODEL_GATEWAY_API_KEY` 改为 LiteLLM virtual key。
3. 全局限流和预算改由 LiteLLM 管理；平台台账照常从 `usage` 计费。

PoC 会对第 1–2 步做一次实测替换（实验 E6）。LiteLLM 镜像按摘要（digest）引用，部署前用 cosign 验签（见 ADR-4 的供应链说明）。另一个可选网关是 agentgateway，它原生支持以托管身份访问 Foundry。

**为什么不在 PoC 直接用 LiteLLM：**

- 需求明确要求"设计接口程序以便未来替换"，自带薄网关正是这个接口的参考实现，便于审计（约数百行）。
- 可以避免在实验环境引入未审计的大型依赖。

### 5.5 独立评估与人工复核

| 层 | 检查 | 失败处理 |
|---|---|---|
| L0 结构 | JSON schema；字段枚举；时间在 bag 范围内 | 带错误信息的修复轮（agent 内，最多 1 次） |
| L1 证据 | 每条结论至少一个证据；引用的帧／BEV 必须在本次轨迹中被工具真实取回并附给模型（帧引用须带 camera，时间戳精确匹配） | REVIEW |
| L2 规则 | 与信号的一致性，例如：`hard_brake` 要求最小纵向加速度低于阈值；`stationary` 要求速度接近 0 | RETRY（附反馈）一次，仍不一致则 REVIEW；规则所需信号在 bag 中缺失时直接 REVIEW |
| L3 LLM judge | 抽样：把结论和证据图（帧与 BEV）交给 `judge-llm` 判断"是否被证据支持" | 不支持则 REVIEW；没有可交给 judge 的证据图时不调用，直接 REVIEW |

**人工复核：**

- PoC 采用事后复核：转为 REVIEW 的任务默认直接以 `needs_review` 状态提交，不占用 bag 窗口、不阻塞批次。`aap submit --review-wait-s` 可让 `BagWorkflow` 先等待 `review_decision` signal，超时后同样以 `needs_review` 提交；等待期间该任务占用一个窗口名额。
- `aap review` 对等待中的任务发 signal；对已提交的任务直接更新台账中的复核结论，之后用 `aap export` 重导出批次，Iceberg 表随之更新。之后可对接 Label Studio、CVAT 或 FiftyOne。

### 5.6 结果交付

- **`commit_result`（幂等）：**
  1. 把结果对象写入确定性路径；
  2. 对结果表执行 `INSERT ... ON CONFLICT (bag_id, recipe_version) DO UPDATE`，内容相同则无变化；
  3. 写入运行台账。
- **`export_to_lake`：** 在 shard 或 batch 完成后，把该批次结果以 Parquet 写入 Iceberg 表：
  - 分区：`recipe_version`、`batch_id`；
  - catalog：PostgreSQL 上的 SQL catalog；
  - 写入方式：按分区覆盖，避免逐 bag 产生大量小文件；
  - 存储认证：PoC 已实测 pyiceberg 0.12 经 adlfs 直接使用 Workload Identity（`DefaultAzureCredential`）读写 ADLS，无需 `adls.token` 回退。warehouse 必须写成 `abfss://` URI，pyiceberg 0.12 不识别 `az://`。
- **下游消费：** Spark、Trino 或 DuckDB 直接查询 Iceberg 表。

### 5.7 可观测性与运行台账

- **运行台账（全量，PostgreSQL → Iceberg）：** 每个 bag 记录以下字段：
  - 状态、步数、工具调用序列；
  - 图像数；
  - 输入／输出／缓存 token、成本；
  - 评估结论、复核路径；
  - recipe_version、trace_id。
- **Trace（OpenTelemetry）：**
  - 每次 `BagWorkflow` 运行一条 trace。trace id 由 workflow id 和 run id 确定性导出，各 activity（图节点、评估、提交）共享同一 trace，无需经事件历史传递上下文；台账记录 `trace_id`。
  - span 覆盖 activity、工具调用（在 worker 侧记录）和网关请求（经 `traceparent` 头延续，带 `gen_ai.*` 属性）。
  - 设置 `OTEL_EXPORTER_OTLP_ENDPOINT` 后导出，可接 Langfuse 或任意 OTLP 后端；PoC 未部署 Langfuse。
  - 功能实验全量采集；规模实验抽样采集。图像以 URI 引用，不内联 base64。
- **关键看板指标：**
  - 合格 bag／小时；
  - $／合格 bag；
  - tokens／bag 分布；
  - 工具调用分布；
  - 429 比例；
  - 重试与复核比例；
  - 长尾耗时。

### 5.8 安全与合规

- **认证：**
  - 平台内无长期密钥。对象存储和 Foundry 都使用 Workload Identity 取得 Entra token。
  - 存储账户禁用共享密钥。
  - 网关的 Foundry 身份只有推理角色。
  - 每个组件使用独立的 ServiceAccount：agent／eval worker 只读存储，tools、io worker 和数据准备可写；只有 io worker 持有 PostgreSQL 凭据，Temporal 使用独立的数据库角色（[deploy/README.md](../deploy/README.md) §2、§4）。第二轮 PoC 已在集群上核对（[poc-report.md](poc-report.md) §10）。
  - 不用 Workload Identity 的 Pod 仍可经 IMDS 取得节点 kubelet 身份的 token，所以 kubelet 身份不授予数据面权限；生产可评估 AKS 的 IMDS 访问限制（预览，deploy/README.md §2）。
- **网络：**
  - API Server 设授权 IP 白名单；
  - 管理 UI 仅允许 port-forward；
  - NetworkPolicy 按 Pod 限定访问：网关只接受 agent／eval worker，bag-tools 只接受 agent worker，PostgreSQL 只接受 io worker、Temporal 和 CNPG（[deploy/k8s/networkpolicy.yaml](../deploy/k8s/networkpolicy.yaml)，第二轮 PoC 已在集群上核对）；
  - 容器以非 root 运行；除 RayJob（Ray 需写 `/tmp` 会话文件）外，根文件系统只读。
- **代码执行：** 工具只读，模型不执行任意代码。后续引入代码工具时，必须放进 gVisor／Kata 沙箱，只读挂载对应 bag 切片。
- **数据：** PoC 只用公开数据集，遵守其许可证（见 §7.1）；生产数据需先做驻留评估和脱敏（人脸、车牌）。
- **供应链：** 依赖锁版本，镜像按摘要引用；LiteLLM 等高风险依赖校验哈希，镜像用 cosign 验签。

---

## 6. 容量与成本模型

**实测输入（2026-12-04，DeepSeek-V4.1-Flash on Foundry）：**

| 图像输入 | image tokens |
|---|---|
| 512×288 | 192 |
| 800×450 | 233 |
| 1280×720 | 578 |
| 1600×900 | 882 |
| 6 × 800×450 | 1,398 |

- `detail` 参数对 token 数无影响。
- 单请求可携带多图，实测 12 张可用。
- 模型能正确识别图像内容。注意：模型目录写的输入模态是"仅文本"，与实测不符，以实测为准。网关启动时的能力探测尚未实现（§8）。

**单 bag 估算（PoC 将以实测替换）：**

- **每 bag 4 次模型调用：**
  - 首轮：6 张关键帧 + 提示词，约 3k tokens；
  - 2 轮取证：上下文累积，约 5k 和 7k tokens；
  - 提交：约 1k tokens。
- **每 bag 合计：** 输入约 15k tokens，输出约 1.5k tokens。

**按 Global Standard 单价**（input $0.30、cached $0.006、output $1.20，均为每百万 token）：

| 指标 | 估算 |
|---|---|
| 单 bag 成本 | 约 $0.0045 + $0.0018 ≈ **$0.0063**（未计入缓存命中） |
| 5M TPM 下的吞吐 | 约 330 bag／分钟 ≈ 5.5 bag／秒 |
| 5,000 RPM 能支撑的吞吐 | 约 1,250 bag／分钟，因此 TPM 是瓶颈 |
| 100 万 bag 总 token | 约 165 亿 tokens |
| 100 万 bag 总时长 | 约 50 小时（单部署满速） |
| 100 万 bag 模型成本 | 约 $6,300 |

**编排并发（Little 定律）：**

- 以 5.5 bag／秒、单 bag 约 60 秒计，在途 bag 约 330 个。
- 以每 bag 约 100 个事件计，Temporal 约每秒写入 550 个历史事件，单个中等规模 PostgreSQL 预计可承载，由 E5 实测验证。

**推论：**

- 瓶颈在模型配额、成本和数据读取，不在编排器。
- 提高吞吐的手段：
  - 多部署／多区域负载均衡；
  - 降低图像分辨率和帧数；
  - 固定 system prompt 前缀，命中缓存（cached 单价仅为 input 的 2%）；
  - 前置规则漏斗，减少进入多轮 agent 的 bag 比例。

---

## 7. PoC 实验计划

### 7.1 数据集

**筛选条件：**

- 无需注册或登录，可匿名 HTTP 下载；
- 许可允许在商业场景中使用（PoC 面向 Tier-1 客户演示，非商用许可直接排除）；
- 尽量覆盖多相机、LiDAR 和车辆总线；
- 只下载小子集；仓库只含下载与转换脚本，不含数据。

**选定（2026-12-04 已实测下载地址可达，未下载全量）：**

| 数据集 | 许可 | 模态 | PoC 用量 | 用途 |
|---|---|---|---|---|
| **A2D2**（Audi） | CC BY-ND 4.0 | 6 路相机、5 个 LiDAR、车辆总线（车速、制动压力、转向角、油门、三轴加速度与角速度、GPS） | `a2d2-preview.tar`（4.63 GB）：3 段连续片段，每段 6 路相机 × 40 帧及对应 LiDAR（已逐条读取 tar 头核实）；另加这 3 个 drive 的 `*_bus_signals.tar`（合计约 0.44 GB） | 多相机 + LiDAR BEV + 总线信号的完整工具链路（E1、E2 的多模态子集） |
| **comma2k19**（comma.ai） | MIT | 1 路前视相机（HEVC，20 fps）、原始 CAN 及解码后的车速／转向／轮速、GNSS、IMU、融合位姿 | 100–200 个 1 分钟片段；按 zip 中央目录做 Range 下载，每段约 45 MB，合计约 5–9 GB | E1 主体规模；E3、E4 的真实负载 |

**组合理由：**

- A2D2 是唯一同时满足"免登录、允许商用、多相机 + LiDAR + 车辆总线"的候选，能覆盖 §5.2 的全部工具。
- comma2k19 许可最宽松、片段多、可精确只下所需片段，用于凑足 E1 的规模。
- 两种原始格式（A2D2 的 PNG／NPZ／JSON 和 comma2k19 的 HEVC／numpy）都转换为同一种 MCAP，顺带验证 ADR-5 的"多源统一格式"。
- 转换用基于 `mcap`／`foxglove-sdk`（MIT）的小型写入器，不依赖 ROS 运行时。

**许可处理：**

- A2D2 的 ND（禁止演绎）条款允许内部制作演绎物，但不得对外分享。标注结果、叠加图、转换后的 MCAP 都可能属于演绎物，因此：
  - 不提交到公开仓库，只保存在实验存储账户中，实验结束随资源删除；
  - 仓库和报告只包含下载／转换脚本和聚合指标（tokens／bag、吞吐、成本），不含逐 bag 标注或图像；
  - 向客户展示 A2D2 上的标注结果前，需法务确认。
- comma2k19 保留署名与许可文本即可。

**下载成本：** 两个来源都是匿名公开访问，出口流量由数据集提供方承担，Azure 入站免费。A2D2 桶位于 eu-central-1，传到 Japan East 属跨区传输，只影响耗时。

**排除的候选：**

| 数据集 | 排除原因 |
|---|---|
| nuScenes、Argoverse 2、KITTI、ONCE、Ford Multi-AV | 非商用许可（NC）；nuScenes 工具链最好（`nuscenes2mcap`），但商用需付费许可 |
| Waymo Open | 需登录，且为非商用协议 |
| ZOD | 需邮件申请，或只能走 BitTorrent |
| Autoware／TIER IV 样例 bag | 未声明许可 |
| Boreas（CC BY 4.0，1 相机 + 128 线 LiDAR，无 CAN）、PandaSet（非官方镜像）、Udacity（最小文件 26 GB） | 可用，作为备选 |

### 7.2 实验矩阵

| 编号 | 实验 | 规模 | 模型 | 验证点 |
|---|---|---|---|---|
| E1 | 功能闭环 | 100–200 个真实片段 | 真实 | 全链路跑通：Temporal → LangGraph → MCP → 网关 → Foundry → 评估 → 提交 → Iceberg |
| E2 | agent 自主取证 | E1 子集 | 真实 | 工具调用分布；预算约束生效；证据引用可核对 |
| E3 | 故障注入 | 约 500 个任务 | 真实或 mock | 杀 worker、杀网关、注入 429、重复提交、Spot 回收。验证 0 丢失、0 重复，以及回放续跑不重做已完成的模型调用 |
| E4 | 吞吐上限 | 约 3k–5k 个任务（真实片段可重复使用，以不同 run 标识区分） | 真实 | 持续 10–15 分钟，逼近 5M TPM；验证 429 处理与背压 |
| E5 | 编排规模 | 5–10 万个 bag 工作流 | mock 后端（固定延迟 + 固定输出） | Temporal、PostgreSQL 的吞吐与资源占用，据此外推百万级 |
| E6 | 网关替换 | E1 子集 | 真实，经 LiteLLM | 只改配置、不改代码即可运行；结果与台账一致 |

### 7.3 成功标准

| # | 标准 |
|---|---|
| S1 | E1 中 ≥ 95% 的任务到达终态；100% 结果通过 schema 校验；每条结果至少有一个可核对的证据引用 |
| S2 | E2 中相当比例的任务发生初始关键帧之外的工具调用；没有任务超出步数或 token 预算 |
| S3 | E3 中丢失任务为 0、重复结果为 0；续跑任务在网关日志中不出现已完成步骤的重复调用 |
| S4 | E4 中持续吞吐达到配额的 60% 以上，且没有因 429 导致的失败 |
| S5 | E5 完成 ≥ 5 万个工作流，给出外推到 100 万 bag 的资源与时长估算 |
| S6 | E6 无代码改动即可运行 |
| S7 | 全部组件用 Helm／清单部署；Azure 专属内容仅限 §4.5 所列的三类配置 |
| S8 | 输出实测的 tokens／bag、$／bag、bag／分钟，并外推百万级成本和时长 |

### 7.4 预算

| 项 | 计划 | 上限与控制 |
|---|---|---|
| 模型 | E1–E6 合计预计 < $100 | 网关预算闸门硬上限 $250（授权额度 $300） |
| 基础设施 | 约 $20／天运行时（详见下表），预计 5–7 天，合计约 $100–150 | 上限 $300（授权额度 $500）；空闲时停止集群；结束后全部删除 |

**基础设施单价（Japan East 按需价，2026-12-04 Retail Prices API；该订阅在 Japan East 不可用 v5 D 系列，故选 v7）：**

| 资源 | 单价 |
|---|---|
| system 节点 D4as_v7 | $0.236／小时 |
| platform 节点 D8as_v7 | $0.473／小时 |
| work 节点 D8as_v7 Spot | 约 $0.087／小时 × 0–3 台，按需开启（Spot 价格浮动） |
| AKS 控制面 | Free tier |
| 其他 | 托管磁盘、ACR Basic、Blob、负载均衡器与公网 IP |

### 7.5 资源生命周期

- 所有新建资源都打标签：`owner=agent`、`task=<task-id>`、`autodelete=true`。
- 本地保存精确的资源清单（不提交到仓库）。
- 实验结束后按清单逐项删除，核实无残留计费项。
- Foundry 租户侧新建的资源组、用户分配托管身份、联合身份凭据与角色分配同样按清单删除。

### 7.6 需批准的事项

1. 本设计（选型与架构）。**已批准。**
2. 跨租户身份：在 Foundry 所在租户新建资源组、用户分配托管身份、联合身份凭据和仅推理角色分配，实验后删除；或改用开发机网关回退方案。**选定回退方案**，Foundry 租户侧不新建任何资源。
3. 实验资源组内的资源规划与预算（§7.4）。**按本节规划批准。**

### 7.7 实施中的设计差异

PoC 按本设计实施，下表列出与 v0.1 文字不一致或 v0.1 未写明之处。实验数据见 [poc-report.md](poc-report.md)。

| 项 | v0.1 | PoC 实施 | 原因与影响 |
|---|---|---|---|
| 网关接入 Foundry | 集群内网关 + 跨租户 Workload Identity | 网关跑在开发机上，使用已有 CLI 登录；经 chisel 反向隧道接入集群，Service 名不变 | 用户选择回退方案（§7.6）。worker 侧无差别；生产应走集群内网关或客户网关（[deploy/README.md](../deploy/README.md) §5.1） |
| 存储网络 | 公网端点 + Workload Identity | private endpoint（blob、dfs）+ 私有 DNS 区域 | 实验订阅的 Azure Policy 强制关闭存储公网访问；生产同样推荐私网 |
| 可观测性 | Langfuse + OpenTelemetry | **未部署 Langfuse**；用 PostgreSQL 台账（每任务 usage、工具序列、评估结论）、网关 Prometheus 指标和 Temporal UI | 控制 PoC 成本与范围。OpenTelemetry 导出在 v0.3 补齐（§7.8），第二轮实验在 Jaeger 中验证了 trace 回看：一条 trace 串起 activity、工具调用和网关请求（[poc-report.md](poc-report.md) §10） |
| 结果台账 | `results`、`runs` 两张表 | 单表 `aap_results`，主键 `(task_id, recipe_version)`，记录 JSON 中含 usage 与评估；`writes` 计数只在内容变化时加 1 | 一张表即可同时证明"不丢"（行数）与"不重"（`writes`） |
| bag 工作流 ID | `bag/{recipe_version}/{bag_id}` | `bag/{recipe_version}/{task_id}`；`task_id` 为 bag id，或 `bag_id~k`（同一 bag 的独立重复任务，用于 E3、E4 放大负载）；复用策略 `ALLOW_DUPLICATE_FAILED_ONLY` | 已完成的任务不会重跑，失败的任务可重新提交。去重依赖 Temporal 保留期（PoC 为 3 天），见 §8 |
| 修复轮 | 预算内 | schema 修复轮不计入 `max_steps`；评估器 RETRY 时额外增加 `retry_extra_steps` 步 | 强制提交后仍能修复一次格式错误 |
| 工具返回 | 图像只给 URI | MCP 工具返回 JSON 文本，其中图像为 URI；`call_model` activity 按预算把 URI 解析为 data URI | 与设计一致，补充说明：图像字节不进入事件历史 |
| 数据准备 | — | comma2k19 的 HEVC 在准备阶段解码为 JPEG 写入 MCAP；A2D2 LiDAR 点按 `cams_lidars.json` 从相机视图坐标转换到车辆坐标系 | 工具读取时无需解码视频，BEV 统一为车辆坐标 |
| 依赖版本 | — | PostgreSQL 18.7（CNPG operator 1.30.2）；镜像需要 `ray[data,default]` | 缺 `default` extra 时 KubeRay RayJob 的 head 不会 Ready |
| 故障注入 | — | mock 网关支持 `error_rate`，按比例返回 429 | E3 中用于验证 activity 重试 |
| LiteLLM | `enable_azure_ad_token_refresh` | 另需 master key（没有 master key 拒绝启动）；`AZURE_CREDENTIAL` 选择凭据类型；`api_version: v1` 可用 | 见 [deploy/gateway/litellm.yaml](../deploy/gateway/litellm.yaml) |

### 7.8 代码审查后的修订（v0.3）

PoC 实验之后，按代码审查修订了实现和本文相应章节。2026-12-07 用修订后的代码在云上做了第二轮实验，结果见 [poc-report.md](poc-report.md) §10；该报告 §0–§9 的数据来自修订前的代码。

- 人工复核改为事后复核（§5.5）；批次的导出与报告只读批次自身分片清单中的任务。
- 网关预算按估算的最大成本预占、按实际 `usage` 结算；预算耗尽时批次自动暂停，任务放回队列（§5.4）。
- 索引版本 2：`frames.parquet`、`lidar.parquet` 取代 `keyframes.parquet` 和预生成缩略图（§5.1）。版本 1 的索引仍可读，工具回退为扫描 MCAP；用 `aap prep --force` 重建。
- 数据准备只作为独立 RayJob 运行，删除了未使用的 `kubernetes` 依赖（§5.1）。
- Batch、Shard 工作流移到独立的 `control` 队列（§4.3）。
- OpenTelemetry trace 贯通 activity、工具调用和网关（§5.7）。
- recipe 的输出 schema 只需遵守少量约定，L2 规则新增 `delta_ge`；scene-event-tagging 升至 0.1.1（§5.3）。
- K8s：按组件拆分身份与 ServiceAccount、Temporal 独立数据库角色、NetworkPolicy、非 root 与只读根文件系统（§5.8）。第二轮 PoC 在集群上核对了身份、数据库权限、securityContext 与网络策略。

---

## 8. 风险与未决事项

| 风险／未决 | 影响 | 应对 |
|---|---|---|
| 模型能力文档与实测不一致（图像输入） | 后续模型版本可能改变行为 | 网关启动时做能力探测；recipe 声明所需能力（均未实现） |
| 自报置信度不可靠 | 自动接受率失真 | 独立评估器 + golden set 校准（生产阶段） |
| Temporal 单 workflow 历史上限 | 批次过大时失败 | 三级分层 + continue-as-new；E5 实测 |
| PostgreSQL 一库多用 | 大规模下相互争抢 | 生产拆分 Temporal 专用集群；numHistoryShards 预先规划 |
| Langfuse 在百万级 trace 下的 ClickHouse 容量 | 观测成本 | 台账全量、trace 抽样 |
| Global 部署的数据驻留 | 合规 | 生产前合规评估；或改用区域／Data Zone 部署、自托管模型 |
| 依赖供应链（LiteLLM 2026 年两次 PyPI 投毒，含 Docker 标签） | 安全 | 锁版本、校验哈希、镜像按摘要引用并 cosign 验签 |
| temporalio-langgraph 1.0.0 发布不足一个月 | 可能遇到未知缺陷或行为变化 | E3 专门验证崩溃回放与幂等；保留"整图单 activity + PostgreSQL checkpointer"回退方案（ADR-2） |
| Langfuse Helm chart 为社区维护；Azure Blob 只支持账户密钥 | 运维与安全策略冲突 | PoC 用集群内 SeaweedFS（S3）；生产评估 ClickHouse Cloud 托管版或自行维护 chart |
| ~~pyiceberg 对 ADLS Workload Identity 的支持未核实~~ | 已解决 | PoC 实测可直接使用 Workload Identity（§5.6） |
| 模型 activity 无心跳，`start_to_close` 为 4 分钟（PoC 实测发现） | worker 被硬杀时，在途模型调用要等满超时才重试，拉长长尾耗时 | 生产给模型 activity 加心跳（流式响应时逐块心跳）或缩短超时 |
| 跨批次去重依赖 Temporal workflow ID 保留期（PoC 实测发现） | 保留期过后重新提交同一任务会重跑并产生模型费用；台账仍只有一行 | 生产在 shard 启动 bag 前先查台账，或拉长保留期 |
| Temporal 存储随保留期内任务数线性增长（PoC 实测发现） | 真实任务约 120 KB／个，其中 PostgreSQL visibility 索引约 27 KB；单 5M TPM 部署、3 天保留期约 95 GB | 按"保留期 × 吞吐 × 约 120 KB"规划磁盘并监控；更大规模时 visibility 改用 Elasticsearch（[poc-report.md](poc-report.md) 发现 14） |
| 公开数据集许可证（A2D2 为 CC BY-ND） | 合规 | 仓库不含数据和逐 bag 标注，只含下载／转换脚本和聚合指标；对外展示 A2D2 演绎结果前需法务确认（§7.1） |

---

## 9. PoC 之后的路线

1. **数据：** 接入客户真实 bag 格式（ROS1／ROS2），扩展预处理；结合规则漏斗筛选进入 agent 的 bag。
2. **模型：** 用 Kueue／Volcano 管理 GPU 队列，以 vLLM 自托管粗筛 VLM；通过网关做多模型路由（粗筛 → 深挖）。
3. **工具：** 增加代码执行工具（agent-sandbox + gVisor／Kata）；接入感知模型输出、地图和高精定位。
4. **质量：** 建立 golden set、回归评估门禁和灰度发布；接入人工复核工具。
5. **治理：** 建设 Agent Registry（recipe 审批、版本发布、工具权限）；接入 OIDC 与策略引擎。
6. **规模：** Temporal 生产化（独立存储、分片规划、多集群）；Iceberg 表维护（压缩、快照过期）。

---

## 10. 参考来源

版本与状态均核对自 2026-12-04 的公开来源和对实验资源的只读查询。

**本地调研材料（未入库）**

- 前期调研：`av-bag-agent-runtime-research-2026-11.md`（Agent 架构与 Runtime 平台）、`agentic-data-processing-and-annotation-platform-2026-12.md`（数据处理与标注平台）、Ray/Spark/Volcano 架构笔记（PDF）。
- 本期调研：开源组件版本核实、价格与配额、模型能力实测（图像 token、视觉语义、deployments 路径）。

**微软与 Azure**

- [Foundry 模型配额与限制](https://learn.microsoft.com/en-us/azure/foundry/foundry-models/quotas-limits)
- [Foundry 直售模型区域可用性](https://learn.microsoft.com/en-us/azure/foundry/foundry-models/concepts/models-sold-directly-by-azure-region-availability)
- [DeepSeek-V4.1-Flash 登陆 Foundry](https://techcommunity.microsoft.com/blog/azure-ai-foundry-blog/deepseek-v4-1-flash-is-coming-to-microsoft-foundry/4556431)
- [AKS 跨租户 Workload Identity](https://learn.microsoft.com/en-us/azure/aks/workload-identity-cross-tenant)
- [AKS 定价](https://azure.microsoft.com/en-us/pricing/details/kubernetes-service/)
- [Azure Retail Prices API](https://prices.azure.com/api/retail/prices)
- [MAF Workflows checkpoint](https://learn.microsoft.com/en-us/agent-framework/workflows/checkpoints)
- [LiteLLM 1.107.0 供应链事件分析（Microsoft Security）](https://www.microsoft.com/en-us/security/blog/2026/10/23/inside-the-litellm-1-107-0-supply-chain-compromise-credential-theft-through-python-startup-hooks/)

**持久化编排与 agent 框架**

- [Temporal Python LangGraph 集成](https://docs.temporal.io/develop/python/integrations/langgraph)、[temporalio-langgraph（PyPI）](https://pypi.org/project/temporalio-langgraph/)
- [Temporal Python MAF 集成](https://docs.temporal.io/develop/python/integrations/microsoft-agent-framework)
- [Temporal workflow 执行限制](https://docs.temporal.io/workflow-execution/limits)、[payload 大小限制](https://docs.temporal.io/troubleshooting/blob-size-limit-error)、[External Storage](https://docs.temporal.io/external-storage)
- [Temporal 自托管部署](https://docs.temporal.io/self-hosted-guide/deployment)、[Temporal Helm charts](https://github.com/temporalio/helm-charts)、[Helm chart 里程碑说明](https://temporal.io/blog/an-important-milestone-for-temporals-helm-charts)
- [LangGraph checkpointers](https://docs.langchain.com/oss/python/langgraph/checkpointers)、[langgraph-checkpoint-postgres](https://pypi.org/project/langgraph-checkpoint-postgres/)
- [Pydantic AI Temporal 集成](https://pydantic.dev/docs/ai/capabilities/durable_execution/temporal/)

**工具、计算与数据格式**

- [MCP Python SDK 新特性](https://py.sdk.modelcontextprotocol.io/whats-new/)、[python-sdk](https://github.com/modelcontextprotocol/python-sdk)
- [Ray Data LLM](https://docs.ray.io/en/latest/data/working-with-llms.html)、[KubeRay](https://github.com/kuberay-project/kuberay)、[KubeRay 迁移说明](https://github.com/kuberay-project/kuberay/issues/5365)
- [MCAP](https://github.com/foxglove/mcap)、[mcap-ros2-support](https://pypi.org/project/mcap-ros2-support/)、[rosbags rosbag2](https://ternaris.gitlab.io/rosbags/topics/rosbag2.html)
- [Kueue v0.21.0](https://github.com/kubernetes-sigs/kueue/releases/tag/v0.21.0)、[Volcano](https://github.com/volcano-sh/volcano)、[agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox)

**模型网关与供应链**

- [LiteLLM Azure provider](https://docs.litellm.ai/docs/providers/azure)
- [LiteLLM 2026-03 安全更新](https://docs.litellm.ai/blog/security-update-march-2026)、[LiteLLM 2026-10 安全事件](https://docs.litellm.ai/blog/security-incident-oct-21-2026)、[PyPI 事件报告](https://blog.pypi.org/posts/2026-04-02-incident-report-litellm-telnyx-supply-chain-attack/)、[Datadog 分析](https://securitylabs.datadoghq.com/articles/litellm-compromised-pypi-docker/)
- [agentgateway Azure 集成](https://agentgateway.dev/docs/kubernetes/latest/integrations/llm/providers/azure/)、[agentgateway](https://github.com/agentgateway/agentgateway)
- [Agent Router 加入 AAIF](https://aaif.io/blog/agent-router-joins-aaif)、[Agent Router 上游认证](https://theagentrouter.ai/docs/capabilities/security/upstream-auth/)
- [Bifrost](https://github.com/maximhq/bifrost)

**观测与数据湖**

- [Langfuse 自托管](https://langfuse.com/self-hosting)、[Kubernetes Helm 部署](https://langfuse.com/self-hosting/deployment/kubernetes-helm)、[Blob 存储配置](https://langfuse.com/self-hosting/deployment/infrastructure/blobstorage)、[OpenTelemetry 接入](https://langfuse.com/integrations/native/opentelemetry)
- [Langfuse 加入 ClickHouse](https://langfuse.com/blog/joining-clickhouse)
- [PyIceberg 配置](https://github.com/apache/iceberg-python/blob/main/mkdocs/docs/configuration.md)

**模型接口**

- [DeepSeek 视觉输入](https://api-docs.deepseek.com/guides/vision/)

**数据集**

- A2D2：[官网](https://a2d2-dataset.github.io/)、[AWS Open Data 登记](https://registry.opendata.aws/aev-a2d2/)、[LICENSE.txt](https://aev-autonomous-driving-dataset.s3.eu-central-1.amazonaws.com/LICENSE.txt)
- comma2k19：[GitHub](https://github.com/commaai/comma2k19)、[Hugging Face](https://huggingface.co/datasets/commaai/comma2k19)
- 备选与排除：[Boreas](https://github.com/utiasASRL/pyboreas)、[nuScenes 商用条款](https://www.nuscenes.org/terms-of-use-commercial)、[Argoverse](https://www.argoverse.org/about.html)、[Waymo Open 条款](https://waymo.com/open/terms/)、[Ford Multi-AV](https://registry.opendata.aws/ford-multi-av-seasonal/)、[Autoware 数据集](https://docs.autoware.org/main/datasets/)
- 转换工具：[foxglove-sdk](https://pypi.org/project/foxglove-sdk/)、[a2d2_to_ros](https://github.com/ros-box/a2d2_to_ros)

**场景参考**

- [Waymo WOD-E2E](https://arxiv.org/abs/2510.26125)
- [VLM corner case 可靠性基准](https://huggingface.co/papers/2611.16767)
- [Databricks：Ray 上的视频 VLM 批推理](https://answers.databricks.com/unlocking-video-data-at-scale-vlm-batch-inference-ray-databricks-419BvLMQxhA)
- [Bosch SDS：GenAI 图像标注](https://bosch-sds.com/customer-success-story/genai-takes-the-wheel-streamlining-image-labeling-for-autonomous-off-highway-vehicles/)
