# AAP 试点操作手册

首次体验请先阅读[产品使用手册](user-guide.md)，按图完成一批合成驾驶片段的复核与交付。本页供配置试点环境和接入数据产线时查阅。

AAP 接受 Spark 预选的候选片段，在 Temporal 内完成逐片段取证、评估和复核。Airflow 等待发布，Spark 用回执读取一个确定的 Iceberg 快照。数据源、模型训练、仿真和车型发布的权限由各自产线管理。

## 1. 从离线演示开始

在仓库根目录使用 Python 3.12、uv 和本地 Temporal CLI。依赖安装完成后，下面的演示使用本机回环地址，`--offline` 使用确定性的模型替身。首次运行会生成五份合成 MCAP、两路相机、点云、轨迹和车辆信号。默认在独立目录保存 Temporal 开发库、结果版本、批次预算和 SQLite Iceberg 目录。

```bash
uv sync --frozen
uv run aap demo --offline --root data/pilot --port 8090
```

浏览器打开 http://127.0.0.1:8090 。可用 `--temporal-bin` 指定 Temporal CLI 可执行文件。按 Ctrl+C 停止进程，用同一目录重启可以继续查看批次和处理等待中的复核。使用新目录可重置试验。`--postgres` 读取 `AAP_PG_DSN` 和 `AAP_ICEBERG_CATALOG_URI`，仅连接本次演示专用的空库。请勿把两个演示目录指向同一数据库。

1. 新建批次，选择“模拟缺少 E 索引”（`missing-index.jsonl`），预检会指出 E 缺索引。换成 `driving.jsonl` 后，6 行去重成 5 个片段，可展开首帧和计价依据。
2. 选择故障演示，让第一次读取 E 失败。预算设为 1 美元模拟额度。要演练预算暂停，改用 0.0001，暂停后提额到 1 再恢复。等待复核秒数默认为 0，工作流会先结束并留下待复核记录。设置正数可演示等待期复核。
3. A 匀速，B 在 8–10 秒制动。点击 B 的结论与证据，查看前视图、速度和轨迹。查看 C 的侧视图后修改摘要，填写理由并接受。D 在关键区间缺测，填写理由并驳回。未通过证据校验的修订不能被接受。
4. 执行“重试失败项”，仅重做 E。等待本轮结束。如果复核发生在结束后，再点“重新对账”。预期审计 5 条、放行 4 条、拒绝 1 条。发布后训练视图包含 A、B、C、E。撤回只改变发布指针，历史审计仍可按版本读取。
5. 另建批次并取消，检查排空状态和回收预览。归档仅清理该批次独占的预览缓存和复核租约。公共原片、证据、历史修订、湖中快照和审计记录保留，试点阶段由管理员按项目保留策略管理。

在另一个终端执行自动验收。每次生成新的批次名和独立演示副本。重复相同提交键的语义由脚本内部检查。

```bash
uv run python examples/demo_cycle.py --budget-pause
uv run python examples/demo_cycle.py
```

脚本还会提交并发等待 C 的第二个批次、核对模拟费用、重复导出、确认消费、回流一条 log sim 反馈、取消另一个批次并连续归档两次。脚本拒绝在实时后端运行。

**使用真实模型。** 去掉 `--offline`，设置 `LITELLM_API_KEY`（代理不在本机 4000 端口时再设 `LITELLM_BASE_URL`），另选目录启动。提交会产生实际费用。请先核实模型的实际部署区域和单价，分别写入 `AAP_MODEL_REGION` 和 `AAP_PRICE_PER_MTOK`。演示服务只监听回环地址，不适合共享环境。

## 2. 候选清单与证据

每个项目独占一套数据根目录、Temporal namespace、结果库与 Iceberg 目录。数据工程将一行一个候选的 JSONL 登记在 `AAP_DATA_ROOT/manifests/`。每个候选指向本项目已经建索引的 MCAP。下面的占位符需要替换为真实获准的元数据。

```json
{"project":"pilot","dataset":"fleet-test","snapshot":"snapshot-17","bag_id":"drive-17","clip_id":"clip-17-a","checksum":"<MCAP SHA256>","start_ns":1000000000,"end_ns":4000000000,"clock":"sensor","calibration":"calib-2","required_sensors":["front","speed_mps"],"preprocessing":"prep-v2","airflow_run":"run-1","reason":"braking","license":"<allowed license>","region":"<approved region>","redacted":true}
```

- `start_ns` 和 `end_ns` 是源时钟上的整数纳秒，两端都包含。省略即选择整包。每个窗口给独立的 `clip_id`。局部窗口生成仅含观测消息的 MCAP 同时复用编码数据，缓存按源版本和窗口区分。时间换算使用 `origin_ns + round(t_s * 1e9)`，原始消息时间精度以索引为准。
- 普通文本清单仍可供 CLI 使用。优先匹配完整的 bag 名，找不到才兼容 `~k` 压测副本。JSONL 中的 bag 名按字面量处理。业务任务用源版本、片段、上下文、项目、配方、模型、工具等构造稳定键，与批次预算无关。`replica` 用于显式区分独立试验。原因说明和 Airflow 运行号不影响复用。
- 重制使用 `aap prep --force`。成功后逻辑索引指向新的 `src-<sha256>`，旧修订可继续访问。`manifests/<name>.failed.txt` 列出失败项，保留原输入参数和名称再加 `--retry-failed` 可只重做这些项。旧版无校验和的索引需要重新构建。
- 相机证据要求实际已展示的相机和时刻。信号和轨迹要求窗口起止，事件还需匹配规则指定的信号列。`quality_*` 的 0、1、2 分别表示缺测、插值和原始时间戳命中。超过 1 秒的空洞不跨越插值。该标记反映 MCAP 到索引的采样过程，上游已做过的插值需另行记录。
- [traffic-analysis](../recipes/traffic-analysis/prompt.md) 的 `road-1` 区分在场、未见、未知、新标签候选。`context.tracks` 用可追踪的临时主体 ID 和米制位置。观测与模块输出不能越过 `end_ns`，预测时限必须更晚。缺失连续轨迹时只允许拒判。对齐的版本对照和感知、预测、规划信息用于辅助归因。缺少模块证据时只能记录现象和待查问题。正式复核带归因的结果需工程师角色。
- 运行 `AAP_DATA_ROOT=$PWD/data/pilot uv run python examples/traffic_candidates.py data/pilot/actors.jsonl` 可生成三个合成窗口。配合真实工具模型及专用 worker 使用 `aap submit --batch-id actors --manifest actors.jsonl --recipe recipes/traffic-analysis --budget 1 --wait`。该命令要求在相同的 `AAP_DATA_ROOT` 下运行，并已配置 LiteLLM、Temporal 和目录库。单进程演示默认只展示场景配方。

## 3. 提交、复核和交付

服务通过 `aap web --host 127.0.0.1 --port 8090` 启动。私有环境需要先运行 [独立组件](../README.md)，并通过受信任的同源身份代理把用户的 Bearer 令牌传给 API 和媒体请求。应用验证 RS256 签名、过期时间、发行方、受众和角色。浏览器静态资源不保存凭据。不要暴露独立的 Temporal、SQL、对象存储、LiteLLM 或运维 CLI 给普通用户。

| 设置 | 用途 |
|---|---|
| `AAP_PROJECT` | 一个服务实例的项目名 |
| `AAP_JWKS_URL`、`AAP_ISSUER`、`AAP_AUDIENCE` | 企业 OIDC 密钥发现、令牌发行方和接口受众 |
| `AAP_ALLOWED_LICENSES`、`AAP_MODEL_REGION` | 逗号分隔的许可名称、经核准的推理区域。由部署方确认实际模型路由，平台对清单进行匹配 |
| `AAP_PG_DSN`、`AAP_ICEBERG_CATALOG_URI`、`AAP_DATA_ROOT` | 共享运行要求 PostgreSQL、独立 SQL 目录及专属存储。开发机本地可使用文件锁 |
| `AAP_RECIPES_DIR`、`AAP_TOOLS_URL`、`AAP_TOOLS_VERSION` | 文件系统配方路径、MCP 服务与工具版本。默认工具版本 `mcp-v2` |
| `LITELLM_BASE_URL`、`LITELLM_API_KEY` | LiteLLM 的 v1 根地址与 key。key 只经环境变量或 Secret 传入 |
| `AAP_PRICE_PER_MTOK` | 每百万 token 单价（美元）`输入,缓存输入,输出`，用于计费与预算。web 和各 worker 必须一致 |
| `AAP_MODEL_VERSION`、`AAP_JUDGE_VERSION` | 覆盖配方中的模型名。LiteLLM 上同名模型更换了实际部署时，用新名字以免复用旧结果 |

角色为 `aap.<项目>.reader`、`operator`、`reviewer`、`engineer`、`publisher`，每个角色都需要完整项目前缀。角色独立授予，使用 UI 至少需要 reader。操作员建批、控制、回流，复核员领取和裁决，归因确认还需 engineer。发布、撤回、归档以及选择自动发布需 publisher。审计使用主体摘要。生产使用前仍应核实身份代理、真实数据脱敏、访问范围与保留策略。

| 接口 | 语义 |
|---|---|
| `GET /api/config`、`GET /api/datasets/{name}` | 当前项目的可选版本与预登记候选 |
| `POST /api/preflight`、`POST /api/batches` | 同一请求体。字段见 [自动演示](../examples/demo_cycle.py)。`hold` 列出要先停下等人的片段。同一提交键重复投递返回原批次，改参数返回冲突 |
| `GET /api/batches/{id}` | 进度、交付、发布、费用和成员。`offset`、`limit`、`state` 支持分页过滤 |
| `GET /api/batches/{id}/tasks/{task}` | 复核上下文、逐步过程、取证、人工介入、命中规则、历史与关联批次。图片逐项请求。`progress=true` 只返回会随运行变化的部分 |
| `GET /api/batches/{id}/tasks/{task}/look?camera=&t_s=` | 复核人查看任意相机（或 `bev`）最接近该时刻的画面，返回实际时间戳 |
| `POST /api/batches/{id}/reviews/{task}/{action}` | `claim / accept / reject / undecidable`。领取租期 15 分钟，决定需 `operation_id`、`revision` 和 `note`。等待期为修订 0，接受时可传完整 `annotation`，其中引用的画面即使 agent 没有取过也会当场核对。冲突后读取最新决定 |
| `POST /api/batches/{id}/reviews/{task}/{hold,release,hint}` | 任务运行中的人工介入：下一步之前暂停、继续、给指令。`hint` 的 `note` 必填；对等待复核的任务，`hint` 会退回给 agent 重做。需要 `operation_id` 和 reviewer 角色 |
| `POST /api/batches/{id}/actions/{action}` | `pause / resume / cancel / retry / export / publish / withdraw / ack / cleanup / archive`。操作键 `operation_id`，发布和消费需 `revision`，确认消费需 `note`，恢复时可传 `budget` |
| `GET /api/batches/{id}/receipts`、`/changes?before=1&after=2` | 查看修订或比较指定两次交付的成员、标签和状态 |
| `GET /api/batches/{id}/results?revision=2` | 读取指定审计快照。附加 `training=true` 要求该修订处于已发布状态，仅返回放行项 |
| `GET /api/labels?label=tag%3Dglare&taxonomy=road-1` | 检索已发布的同类片段。可重复传入 `label` 取交集，一级分类支持 `group=visibility`、`group=road_layout`、`group=traffic` 和 `group=other` |
| `POST /api/batches/{id}/feedback` | 传入 `task_id, revision, training_snapshot, model_version, kind, case_id, outcome`。支持 `evaluation / log_sim / world_sim`。轨迹反馈另传 `verification_start_ns, verification_end_ns`，两者均晚于观测窗。返回关联的标注修订和下一批候选名。事后结果单独存储 |

Iceberg 的 `aap.results` 是审计表。复核或纠错后重新导出，已发布指针保持原意，直到授权发布新修订。存在失败、无效、缺行、待复核或无放行项时禁止发布。共享任务的每个批次单独重新对账。`aap report --batch-id <批次> --recipe-version <版本> --revision 2` 汇总该次交付的状态、用量和费用。

## 4. Airflow、Spark 与质量验收

[Airflow 2.11 示例](../examples/airflow_aap.py) 读取 `AAP_URL` 和运行时身份。触发参数 `partition, dataset, recipe, budget` 必填，可选 `clips`、`policy`。分区、数据名、配方共同构成提交键。传入完整版本号。等待传感器采用 reschedule，失败会阻断下游，需人工复核时等待已发布且未过期的交付。Spark 和 Airflow 示例可通过受控运行环境注入 `AAP_ACCESS_TOKEN`，请勿在代码或参数中填写凭据。

```bash
spark-submit --jars "$ICEBERG_RUNTIME_JAR" examples/spark_consume.py "$BATCH" data/pilot/manifests/driving.jsonl --revision 2
```

[Spark 示例](../examples/spark_consume.py) 适用 Spark 3.5 和对应的 Iceberg runtime。按回执中 metadata 路径、snapshot ID、配方和批次读取，按数据集、快照、源 bag、片段回连，并逐条比较训练 API 的任务键、修订和标注。下游需要读取该存储的权限。示例会在 driver 上保存已发布结果以便逐条核验，适合试点规模。

```bash
export AAP_DATA_ROOT=$PWD/data/pilot
uv run python examples/demo_quality.py > data/pilot/fixture-votes.jsonl
uv run aap quality freeze --reviews data/pilot/fixture-votes.jsonl --output data/pilot/fixture-gold.json
uv run aap quality score --gold data/pilot/fixture-gold.json --batch-id "$BATCH" --revision 2
```

[测试投票样例](../examples/demo_quality.py) 来自合成数据定义，仅验证统计链路。正式金标由质量团队提供盲测与开发集清单，使用不同的复核人代号。两票不一致时第三票仲裁。同一源校验和不得跨开发集和盲测集。分层字段为 `scene / sensors / region / lighting`。标签形式见 [quality.py](../src/aap/quality.py)。置信区间为 95% Wilson 区间，事件按同类最大重叠进行一对一贪心匹配，漏检为 0。误放率分母为抽检到的放行项，检查样本是否允许放行及离散标签集合是否匹配，事件区间另报 IoU。只有业务方确认后才在上游准入步骤传 `--max-false-accept`，其上置信限超过阈值或缺少放行样本时命令返回 2。默认没有启用自动质量阈值。

## 5. 升级与故障处理

- 部署前运行 `uv run python examples/release_check.py "$HISTORIES"`。目录内每份 JSON 是一条已导出的 Temporal 历史。先校验配方、工具，再逐条回放。显式传入 `--live` 才会调用已配置的模型进行图片、工具和 JSON 能力探测，会产生少量费用。
- `AAP_REQUIRED_RECIPES` 指定必须可回放的版本，`AAP_ENABLED_RECIPES` 指定可新建批次的版本，均为逗号分隔。所有 worker 安装相同配方和兼容工具。先在隔离项目开放新版本，回退时停止新派单并切换允许列表。旧版本目录随在途任务和历史保留。原 PoC 的无修订结果和旧批次清单须先迁移，新版不要直接覆盖其生产库。
- **模型中断。** 连不上 LiteLLM 时调用没有送达，不产生费用，任务会等待约 1 小时并自动续跑。已送达但没有回答的调用最多尝试 8 次，每次都可能已计费，按上限记入 `unknown`，工作台在费用下方注明。费用按 token 用量和 `AAP_PRICE_PER_MTOK` 估算，折扣和最终发票需另行核对。
- **预算。** 每个任务开始前按配方上限预留，完成后按实际结算，状态在 `manifests/batches/<批次>/spend.json`。余额不足时批次暂停，提高预算后恢复。需要跨批次的总额限制时，在 LiteLLM 的 key 上设置。
- **从网关版本升级。** 新的任务工作流不能续跑旧代码启动的任务。升级前先暂停派单，等在途批次结束，再替换全部 worker。
- IO worker 自动尝试补齐 PostgreSQL 已提交的待同步镜像。未确认提交的不可变对象可能成为孤儿。试点回收仅清理明确归属于本批次的临时对象。跨项目生命周期和清理策略仍由独立运维流程负责。
