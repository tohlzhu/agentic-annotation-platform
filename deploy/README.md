# 部署手册

如果只想在本机体验标注工作台，请先按[产品使用手册](../docs/user-guide.md)启动 Demo，无需创建云资源。

本手册对应 [docs/design.md](../docs/design.md) §4.5–4.6，按 Azure PoC 环境实际执行过的顺序整理。IDC 侧差异见文末。所有名称都是占位符，按自己的环境替换。

## 试点版部署差异

先阅读[试点操作手册](../docs/pilot.md)。共享运行按项目隔离 Temporal namespace、账本、数据根目录和目录库。API 通过受信任的同源身份代理传递用户身份。独立部署 Web 进程使用 `aap web --host 0.0.0.0`，只在内网代理后提供服务。演示入口 `aap demo` 仅供本机使用。

模型统一经 LiteLLM 调用（§5.1）。批次预算和调用日志保存在 `AAP_DATA_ROOT` 下，不需要额外的持久卷。从带自建网关的旧版升级时，先等在途批次结束，再替换全部 worker：新的任务工作流不能续跑旧代码启动的任务。

## 0. 组件与版本

| 组件 | 版本（PoC 实测） | 安装方式 |
|---|---|---|
| Kubernetes（AKS） | 1.36，Azure CNI overlay + Cilium | `az aks create` |
| CloudNativePG | chart 0.29.2 / operator 1.30.2（PostgreSQL 18.7） | [helm/cnpg-values.yaml](helm/cnpg-values.yaml) |
| Temporal | chart 1.8.0（server 1.32.2，UI 2.56.1） | [helm/temporal-values.yaml](helm/temporal-values.yaml) |
| KubeRay | operator 1.8.0，Ray 2.60.1 | [helm/kuberay-values.yaml](helm/kuberay-values.yaml) |
| 平台进程 | 本仓库镜像（[Dockerfile](../Dockerfile)） | [k8s/aap.yaml](k8s/aap.yaml) |
| LiteLLM | 由使用方提供，本仓库不部署 | §5.1 |

## 1. 变量

```bash
export AZ_SUB=<subscription-name-or-id> RG=<resource-group> LOC=<region>
export AKS=<aks-name> ACR=<acr-name> ST=<storage-account> UAMI=<identity-name>
export TAGS="owner=<owner> task=<task-id> autodelete=true"
```

所有 `az` 命令都显式带 `--subscription`，避免修改共享的 CLI 默认订阅。

## 2. Azure 资源

```bash
# 镜像仓库、存储（ADLS Gen2，禁用共享密钥）、工作负载身份
az acr create -g $RG -n $ACR --sku Basic -l $LOC --admin-enabled false --tags $TAGS --subscription $AZ_SUB
az storage account create -g $RG -n $ST -l $LOC --sku Standard_LRS --kind StorageV2 --hns true \
  --allow-shared-key-access false --allow-blob-public-access false --min-tls-version TLS1_2 --tags $TAGS --subscription $AZ_SUB
for id in reader writer; do az identity create -g $RG -n $UAMI-$id -l $LOC --tags $TAGS --subscription $AZ_SUB; done

ST_ID=$(az storage account show -g $RG -n $ST --subscription $AZ_SUB --query id -o tsv)
principal() { az identity show -g $RG -n $UAMI-$1 --subscription $AZ_SUB --query principalId -o tsv; }
az role assignment create --assignee-object-id "$(principal writer)" --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" --scope $ST_ID --subscription $AZ_SUB
# reader 可读全部对象，只能写 calls/（模型调用日志）
set +H   # 交互式 bash 会把下面的 ! 当作历史展开
B=Microsoft.Storage/storageAccounts/blobServices/containers/blobs
CALLS_ONLY="((!(ActionMatches{'$B/write'}) AND !(ActionMatches{'$B/add/action'}) AND !(ActionMatches{'$B/delete'}) \
  AND !(ActionMatches{'$B/move/action'})) OR (@Resource[$B:path] StringLike 'calls/*'))"
az role assignment create --assignee-object-id "$(principal reader)" --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" --scope $ST_ID --subscription $AZ_SUB --condition-version 2.0 --condition "$CALLS_ONLY"

# AKS：OIDC issuer + Workload Identity；API server 只允许运维机出口 IP
az aks create -g $RG -n $AKS -l $LOC --subscription $AZ_SUB --tier free \
  --nodepool-name system --node-vm-size Standard_D4as_v7 --node-count 1 --node-osdisk-size 64 --node-osdisk-type Managed \
  --network-plugin azure --network-plugin-mode overlay --network-dataplane cilium \
  --enable-oidc-issuer --enable-workload-identity \
  --api-server-authorized-ip-ranges <operator-ip>/32 --attach-acr $ACR --no-ssh-key --tags $TAGS --nodepool-tags $TAGS
az aks nodepool add -g $RG --cluster-name $AKS --subscription $AZ_SUB -n platform --mode User -s Standard_D8as_v7 -c 1 \
  --node-osdisk-size 64 --node-osdisk-type Managed --labels pool=platform --tags $TAGS
az aks nodepool add -g $RG --cluster-name $AKS --subscription $AZ_SUB -n work --mode User -s Standard_D8as_v7 \
  --priority Spot --eviction-policy Delete --spot-max-price -1 --enable-cluster-autoscaler --min-count 0 --max-count 3 -c 1 \
  --node-osdisk-size 64 --node-osdisk-type Managed --labels pool=work --tags $TAGS

# 工作负载身份 <-> 各组件 ServiceAccount（k8s/serviceaccount-azure.yaml）
ISSUER=$(az aks show -g $RG -n $AKS --subscription $AZ_SUB --query oidcIssuerProfile.issuerUrl -o tsv)
for pair in reader:aap-agent reader:aap-eval writer:aap-tools writer:aap-io writer:aap-prep; do
  az identity federated-credential create -g $RG --identity-name $UAMI-${pair%%:*} -n fic-${pair#*:} --issuer "$ISSUER" \
    --subject system:serviceaccount:aap:${pair#*:} --audiences api://AzureADTokenExchange --subscription $AZ_SUB
done
```

**权限拆分。** 每个组件有自己的 ServiceAccount。agent、eval worker 用 reader 身份：读帧、BEV 图和信号，只能写 `calls/`（模型调用日志，worker 被杀后据此不重复付费）；tools、io worker 和数据准备用读写身份；control worker 只连 Temporal，不绑定身份。PostgreSQL 凭据只注入 io worker。写权限目前覆盖整个容器；要按目录收紧（tools 只写 `derived/`，io 只写 `results/`、`manifests/`、`lake/`、`calls/` 和复核时补取的 `derived/`），可以在角色分配上加 ABAC 路径条件，或把这些目录拆到不同容器。第二轮 PoC 在集群上核对过当时的拆分（agent、eval 完全只读；`calls/` 的写权限条件是之后加的，尚未在 Azure 上验证）：agent、eval 写存储返回 403，tools 能写 `derived/`，io 能写 `results/`；control Pod 不挂载 ServiceAccount token，也没有 Workload Identity 环境变量。

**节点身份。** 不用 Workload Identity 的 Pod（如 control worker）仍能经 IMDS（`169.254.169.254`）取得节点 kubelet 身份的 token，PoC 中实测如此。该身份默认只有 ACR 拉取权限，PoC 中用它访问存储被拒绝（`AuthorizationPermissionMismatch`）。但给 kubelet 身份加的任何角色都对节点上的全部 Pod 生效，所以不要给它授予数据面权限。生产可以评估 AKS 的 [IMDS 访问限制](https://learn.microsoft.com/azure/aks/imds-restriction)（`--enable-imds-restriction`）。该功能处于预览阶段，与部分插件不兼容，PoC 未启用。

**存储私网访问。** 很多组织用 Azure Policy 强制关闭存储账户的公网访问，PoC 环境就是如此。此时用 private endpoint 接入 AKS 子网。这个做法在生产环境同样推荐：

```bash
NRG=$(az aks show -g $RG -n $AKS --subscription $AZ_SUB --query nodeResourceGroup -o tsv)
VNET=$(az network vnet list -g $NRG --subscription $AZ_SUB --query "[0].name" -o tsv)
VNET_ID=$(az network vnet show -g $NRG -n $VNET --subscription $AZ_SUB --query id -o tsv)
SUBNET_ID=$(az network vnet subnet show -g $NRG --vnet-name $VNET -n aks-subnet --subscription $AZ_SUB --query id -o tsv)
for z in blob dfs; do
  az network private-dns zone create -g $RG -n privatelink.$z.core.windows.net --tags $TAGS --subscription $AZ_SUB
  az network private-dns link vnet create -g $RG -z privatelink.$z.core.windows.net -n link-aks-vnet -v $VNET_ID -e false --subscription $AZ_SUB
  az network private-endpoint create -g $RG -n pe-$ST-$z --subnet $SUBNET_ID --private-connection-resource-id $ST_ID \
    --group-id $z --connection-name pec-$ST-$z --tags $TAGS --subscription $AZ_SUB
  az network private-endpoint dns-zone-group create -g $RG --endpoint-name pe-$ST-$z -n default \
    --private-dns-zone privatelink.$z.core.windows.net --zone-name $z --subscription $AZ_SUB
done
# 公网数据面不可达时，容器（文件系统）经 ARM 管理面创建
az storage container-rm create -n aap --storage-account $ST -g $RG --public-access off --subscription $AZ_SUB
```

删除时先删 private endpoint，再删 AKS 集群（endpoint 的 NIC 位于 AKS 托管 VNet 中）。

## 3. 镜像

```bash
az acr build -r $ACR --subscription $AZ_SUB -t aap:<tag> --platform linux/amd64 .
```

镜像带 `ray[data,default]`。KubeRay RayJob 通过 Ray dashboard 的 Job API 提交任务，head 的探针也检查 dashboard agent，缺少 `default` extra 时 head 永远不会 Ready。

## 4. 集群基础组件

```bash
az aks get-credentials -g $RG -n $AKS --subscription $AZ_SUB -f ./kubeconfig && export KUBECONFIG=$PWD/kubeconfig
helm repo add cnpg https://cloudnative-pg.github.io/charts
helm repo add kuberay https://kuberay-project.github.io/kuberay-helm/
helm repo add temporal https://go.temporal.io/helm-charts
helm upgrade --install cnpg cnpg/cloudnative-pg --version 0.29.2 -n cnpg-system --create-namespace -f deploy/helm/cnpg-values.yaml --wait
helm upgrade --install kuberay kuberay/kuberay-operator --version 1.8.0 -n kuberay-system --create-namespace -f deploy/helm/kuberay-values.yaml --wait

kubectl create namespace aap
kubectl create secret generic pg-temporal -n aap --type=kubernetes.io/basic-auth \
  --from-literal=username=temporal --from-literal=password="$(openssl rand -hex 24)"
kubectl apply -n aap -f deploy/k8s/postgres.yaml          # Cluster pg + databases temporal / temporal_visibility
kubectl wait -n aap --for=condition=Ready cluster/pg --timeout=10m
helm upgrade --install temporal temporal/temporal --version 1.8.0 -n aap -f deploy/helm/temporal-values.yaml --wait --timeout 10m
```

Temporal chart 1.8.0 的 schema 配置是按 datastore 设置的（`createDatabase` / `manageSchema`），旧版 `schema.setup` 键不再生效。数据库由 CNPG `Database` 资源创建，所以 `createDatabase: false`。Temporal 的两个库归 role `temporal` 所有，台账与 Iceberg catalog 所在的库 `aap` 归 role `aap` 所有，两者互不授权。第二轮 PoC 在集群上核对过：Temporal 以 role `temporal` 连接；两个 role 都读写不了对方库中的表，也不能在对方库的 `public` schema 建表。库级 `CONNECT` 仍保持 PostgreSQL 的默认设置，对 `PUBLIC` 开放。

## 5. 平台进程

```bash
export AZURE_READER_CLIENT_ID=$(az identity show -g $RG -n $UAMI-reader --subscription $AZ_SUB --query clientId -o tsv)
export AZURE_WRITER_CLIENT_ID=$(az identity show -g $RG -n $UAMI-writer --subscription $AZ_SUB --query clientId -o tsv)
envsubst '$AZURE_READER_CLIENT_ID $AZURE_WRITER_CLIENT_ID' < deploy/k8s/serviceaccount-azure.yaml | kubectl apply -n aap -f -

export AAP_IMAGE=$ACR.azurecr.io/aap:<tag>
export AAP_DATA_ROOT=abfss://aap@$ST.dfs.core.windows.net
export AZURE_STORAGE_ACCOUNT_NAME=$ST
export LITELLM_BASE_URL=http://<litellm-service>:4000/v1
read -rsp "LiteLLM key: " LITELLM_API_KEY
printf '%s' "$LITELLM_API_KEY" | kubectl create secret generic litellm-key -n aap --from-file=api-key=/dev/stdin
envsubst '$AAP_IMAGE $AAP_DATA_ROOT $AZURE_STORAGE_ACCOUNT_NAME $LITELLM_BASE_URL' < deploy/k8s/aap.yaml | kubectl apply -n aap -f -
kubectl apply -n aap -f deploy/k8s/networkpolicy.yaml
```

[k8s/aap.yaml](k8s/aap.yaml) 中每个队列一个 Deployment。`aap-worker-control` 只跑批次与分片工作流，放在按需节点池上，Spot 回收 work 池时编排不受影响。agent worker 和 tools 用 `topologySpreadConstraints` 按节点分散，并要求至少两台 work 节点（`minDomains: 2`），work 池因此至少保持两台节点。分散按 ReplicaSet 计算（`matchLabelKeys: [pod-template-hash]`），滚动更新后的新副本同样均匀分布。一次 Spot 回收最多带走一半副本；补上的副本等新节点就绪，不会挤到剩下的节点上（[poc-report.md](../docs/poc-report.md) §10）。容器以镜像内的非 root 用户运行，根文件系统只读，`/tmp` 为 emptyDir。[k8s/networkpolicy.yaml](k8s/networkpolicy.yaml) 只放行必要的入站流量：tools 只接受 agent worker 访问，PostgreSQL 只接受 io worker、Temporal 和 CNPG operator 访问。Temporal 未加策略。第二轮 PoC 在集群上核对过：5 个 Deployment 都以 uid 10001 运行，`/app` 只读，`/tmp` 可写。策略放行的连接都可达：agent → tools，io → PostgreSQL，control → Temporal。其余组合都超时，例如 eval、io → tools，agent、eval、control、tools → PostgreSQL。

| 变量 | 用途 |
|---|---|
| `AAP_IMAGE` | 平台镜像 |
| `AAP_DATA_ROOT` | 数据根：bag、索引、派生物、结果、Iceberg 表。Azure 上用 `abfss://<container>@<account>.dfs.core.windows.net`；PyIceberg 0.12 不识别 `az://` |
| `AZURE_STORAGE_ACCOUNT_NAME` | adlfs 账户名。不提供密钥或 SAS 时，adlfs 回落到 `DefaultAzureCredential`（Workload Identity） |
| `LITELLM_BASE_URL` | LiteLLM 的 v1 根地址，agent、eval worker 必须能访问。key 来自 Secret `litellm-key` |

其余运行参数在 `aap-config` ConfigMap 与各 Deployment 中：`TEMPORAL_ADDRESS`、`AAP_TOOLS_URL`、`LITELLM_BASE_URL`、`AAP_PG_DSN`、`AAP_ICEBERG_CATALOG_URI`、`AAP_MAX_ACTIVITIES`。PostgreSQL 口令来自 CNPG 生成的 Secret `pg-app`，DSN 在 io worker 内由 `$(PGPASSWORD)` 拼接，不写入任何清单。设置 `OTEL_EXPORTER_OTLP_ENDPOINT`（ConfigMap 中有注释示例）后，worker 导出 trace（工具调用的 span 记在 worker 侧），并经 `traceparent` 头把 trace 传给 LiteLLM；一个 bag 的工作流运行对应一条 trace，台账记录 `trace_id`（design.md §5.7）。

tools、worker 进程内缓存 manifest、信号和工具 schema。`aap prep --force` 重新转换已有 bag，或升级工具定义后，需要 `kubectl rollout restart` 相应 Deployment。

### 5.1 LiteLLM

agent 和 eval worker 用 `LITELLM_BASE_URL` 和 `LITELLM_API_KEY` 调用 LiteLLM。上游地址、认证、路由和限流都在 LiteLLM 上配置，平台不接触上游凭据。

- `model_list` 中要有配方使用的模型名，目前两个配方的标注和抽检都用 `FW-DeepSeek-V4.1-Flash-1214`。模型需要支持图像输入、工具调用和 JSON 输出。
- 开发机上只监听 `127.0.0.1` 的 LiteLLM，集群内的 Pod 访问不到。集群需要一个可达的 LiteLLM 地址。
- 建议给平台单独签发 key，并在 LiteLLM 上为它设总额上限。平台自己的预算按批次控制。
- LiteLLM 2026 年发生过两次供应链投毒（design.md ADR-4）。自行部署时按摘要固定镜像，并用 cosign 验签。
- 部署后运行 `uv run python examples/release_check.py --live "$HISTORIES"`，检查图片、工具和 JSON 能力，会产生少量费用。

更换 key 后更新 Secret，再重启两个 worker：

```bash
kubectl rollout restart -n aap deploy/aap-worker-agent deploy/aap-worker-eval
```

## 6. 数据准备

- **comma2k19**（MIT）：用 RayJob 在集群内直接按 HTTP Range 读公开 zip，不落地原始数据。

  ```bash
  envsubst '$AAP_IMAGE' < deploy/k8s/rayjob-prep.yaml | kubectl apply -n aap -f -
  ```

- **A2D2**（CC BY-ND 4.0）：原始数据需自行下载，再用 `aap prep --a2d2-root <dir> --name <manifest>` 转换。转换可以在集群外进行，结果写到 `AAP_DATA_ROOT` 下；也可以把 `bags/`、`index/` 目录打包，经 `kubectl exec -i` 灌进 io worker 写入存储。由 A2D2 派生的 bag、帧和标注受原许可约束，不要放进公开仓库。

产物为 `bags/`、`index/` 和 `manifests/<name>.txt`（每行一个 bag id），重复执行是幂等的。全部 bag 都转换失败时不改写已有的 manifest。

索引版本 2 只记录帧与 LiDAR 的时间戳和尺寸（`frames.parquet`、`lidar.parquet`），不再预生成缩略图；工具按需渲染并缓存到 `derived/`。版本 1 的旧索引仍可用，工具回退为扫描 MCAP，速度较慢。要升级旧 bag，用 `aap prep --force` 重新转换。`--force` 会先删除该 bag 的旧索引和 `derived/` 缓存，转换失败的 bag 下次会重试，不会被当作已完成而跳过。

## 7. 运行批次

```bash
X="kubectl exec -n aap deploy/aap-worker-io --"
$X aap submit --batch-id <batch> --manifest manifests/<name>.txt --recipe /app/recipes/scene-event-tagging
$X aap status --batch-id <batch>
$X aap report --batch-id <batch> --recipe-version <recipe-version>
$X aap export --batch-id <batch> --recipe-version <recipe-version>   # 重新导出到 Iceberg（幂等）
kubectl port-forward -n aap svc/temporal-web 8080:8080      # Temporal UI
```

人工复核在批次结束后进行：`aap review` 更新台账中 `needs_review` 记录的结论，再用 `aap export` 重导出该批次。批次成员来自批次自身的分片清单，用新 batch id 重跑部分任务不会改变旧批次的导出范围。用 `--budget <美元>` 提交的批次在余额不够开始下一个任务时自动暂停。执行 `aap resume --batch-id <batch> --budget <新额度>` 继续。`aap status` 顶层的 `counts` 只汇总已结束的 shard；运行中 shard 已完成的计数和队列中待跑的任务数在 `running` 字段中。

## 8. 停止与清理

```bash
az aks stop -g $RG -n $AKS --subscription $AZ_SUB      # 空闲时停止计算；磁盘、存储、ACR 仍计费
```

按创建清单逐项删除，顺序如下：

1. private endpoint
2. AKS（含节点资源组）
3. 私有 DNS 区域及其 VNet 链接
4. ACR、存储账户
5. 身份及联合凭据
6. 角色分配

不要按标签或资源组批量删除。

PoC 中第一次 `az aks delete` 失败：托管 VNet 有两个子网关联了 NSG，删除 NSG 时 VNet 仍被 work 节点池的 VMSS 占用，节点资源组因此删不掉，Spot 节点继续运行。处理方法如下：

1. 在节点资源组中按名称依次删除 VMSS、VNet、NSG；
2. 重新执行 `az aks delete`；
3. 确认 `az group exists -n <节点资源组>` 返回 `false`。

删除后务必按上面第 3 步核实。

## 9. IDC 部署差异

| 项 | Azure | IDC |
|---|---|---|
| 对象存储 | ADLS Gen2（`abfss://`）+ Workload Identity | S3 兼容存储（MinIO、Ceph RGW），`AAP_DATA_ROOT=s3://<bucket>`。需要在镜像中加入 `s3fs`，凭据经 Secret 注入 `AWS_*` 环境变量。PoC 未验证 |
| ServiceAccount | [k8s/serviceaccount-azure.yaml](k8s/serviceaccount-azure.yaml) | 同名的普通 ServiceAccount（`aap-agent`、`aap-eval`、`aap-tools`、`aap-io`、`aap-prep`），按组件注入只读或读写的 S3 凭据；去掉 Pod 上的 `azure.workload.identity/use` 标签（不带也无副作用） |
| 存储类 | `managed-csi-premium` | 本地 CSI（如 Ceph RBD、Longhorn），改 [k8s/postgres.yaml](k8s/postgres.yaml) |
| 节点选择 | `pool=platform` / `pool=work`，Spot 容忍 | 给节点打同样的 `pool` 标签；没有 Spot 时容忍项无害 |
| operator 节点 | `kubernetes.azure.com/mode: system` | 改 [helm/cnpg-values.yaml](helm/cnpg-values.yaml)、[helm/kuberay-values.yaml](helm/kuberay-values.yaml) 中的 nodeSelector |
| 模型 | LiteLLM（§5.1） | 相同，上游可以是自托管的 vLLM |
