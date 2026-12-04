# 部署手册

本手册对应 [docs/design.md](../docs/design.md) §4.5–4.6，按 Azure PoC 环境实际执行过的顺序整理。IDC 侧差异见文末。所有名称都是占位符，按自己的环境替换。

## 0. 组件与版本

| 组件 | 版本（PoC 实测） | 安装方式 |
|---|---|---|
| Kubernetes（AKS） | 1.36，Azure CNI overlay + Cilium | `az aks create` |
| CloudNativePG | chart 0.29.2 / operator 1.30.2（PostgreSQL 18.7） | [helm/cnpg-values.yaml](helm/cnpg-values.yaml) |
| Temporal | chart 1.8.0（server 1.32.2，UI 2.56.1） | [helm/temporal-values.yaml](helm/temporal-values.yaml) |
| KubeRay | operator 1.8.0，Ray 2.60.1 | [helm/kuberay-values.yaml](helm/kuberay-values.yaml) |
| 平台进程 | 本仓库镜像（[Dockerfile](../Dockerfile)） | [k8s/aap.yaml](k8s/aap.yaml) |
| 隧道（仅回退方案） | chisel 1.12.0 | [k8s/tunnel.yaml](k8s/tunnel.yaml) |
| LiteLLM（可选） | 1.112.1 | [gateway/litellm.yaml](gateway/litellm.yaml) |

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
az identity create -g $RG -n $UAMI -l $LOC --tags $TAGS --subscription $AZ_SUB

ST_ID=$(az storage account show -g $RG -n $ST --subscription $AZ_SUB --query id -o tsv)
az role assignment create --assignee-object-id "$(az identity show -g $RG -n $UAMI --subscription $AZ_SUB --query principalId -o tsv)" \
  --assignee-principal-type ServicePrincipal --role "Storage Blob Data Contributor" --scope $ST_ID --subscription $AZ_SUB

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

# 工作负载身份 <-> ServiceAccount aap/aap
ISSUER=$(az aks show -g $RG -n $AKS --subscription $AZ_SUB --query oidcIssuerProfile.issuerUrl -o tsv)
az identity federated-credential create -g $RG --identity-name $UAMI -n fic-aap-sa --issuer "$ISSUER" \
  --subject system:serviceaccount:aap:aap --audiences api://AzureADTokenExchange --subscription $AZ_SUB
```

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
kubectl apply -n aap -f deploy/k8s/postgres.yaml          # Cluster pg + databases temporal / temporal_visibility
kubectl wait -n aap --for=condition=Ready cluster/pg --timeout=10m
helm upgrade --install temporal temporal/temporal --version 1.8.0 -n aap -f deploy/helm/temporal-values.yaml --wait --timeout 10m
```

Temporal chart 1.8.0 的 schema 配置是按 datastore 设置的（`createDatabase` / `manageSchema`），旧版 `schema.setup` 键不再生效。数据库由 CNPG `Database` 资源创建，role `aap` 本身没有建库权限，所以 `createDatabase: false`。

## 5. 平台进程

```bash
export AZURE_CLIENT_ID=$(az identity show -g $RG -n $UAMI --subscription $AZ_SUB --query clientId -o tsv)
envsubst '$AZURE_CLIENT_ID' < deploy/k8s/serviceaccount-azure.yaml | kubectl apply -n aap -f -

export AAP_IMAGE=$ACR.azurecr.io/aap:<tag>
export AAP_DATA_ROOT=abfss://aap@$ST.dfs.core.windows.net
export AZURE_STORAGE_ACCOUNT_NAME=$ST
kubectl create configmap gateway-mock -n aap --from-file=gateway.yaml=deploy/gateway/gateway-mock.yaml
envsubst '$AAP_IMAGE $AAP_DATA_ROOT $AZURE_STORAGE_ACCOUNT_NAME' < deploy/k8s/aap.yaml | kubectl apply -n aap -f -
```

| 变量 | 用途 |
|---|---|
| `AAP_IMAGE` | 平台镜像 |
| `AAP_DATA_ROOT` | 数据根：bag、索引、派生物、结果、Iceberg 表。Azure 上用 `abfss://<container>@<account>.dfs.core.windows.net`；PyIceberg 0.12 不识别 `az://` |
| `AZURE_STORAGE_ACCOUNT_NAME` | adlfs 账户名。不提供密钥或 SAS 时，adlfs 回落到 `DefaultAzureCredential`（Workload Identity） |

其余运行参数在 `aap-config` ConfigMap 与各 Deployment 中：`TEMPORAL_ADDRESS`、`AAP_TOOLS_URL`、`MODEL_GATEWAY_BASE_URL`、`AAP_PG_DSN`、`AAP_ICEBERG_CATALOG_URI`、`AAP_MAX_ACTIVITIES`。PostgreSQL 口令来自 CNPG 生成的 Secret `pg-app`，DSN 在 Pod 内由 `$(PGPASSWORD)` 拼接，不写入任何清单。

### 5.1 模型网关（三选一）

worker 只认 `MODEL_GATEWAY_BASE_URL`（默认 `http://model-gateway:8000/v1`）和可选的 `MODEL_GATEWAY_API_KEY`（来自 Secret `model-gateway-key`），后端怎么换都不改代码。

1. **集群内 `aap gateway`**：AKS 与 Foundry 在同一租户，或已配置跨租户 Workload Identity（design.md §4.6）时使用。用 [gateway/gateway.yaml](gateway/gateway.yaml) 作 ConfigMap 运行 `aap gateway`，设置 `GATEWAY_AZURE_CREDENTIAL=default`，并建 Service `model-gateway`。身份需要 Foundry 资源上的 Cognitive Services OpenAI User 角色。PoC 未走这条路，因为实验订阅与 Foundry 不在同一租户，用户也选择不在 Foundry 租户新建身份。
2. **开发机网关 + 反向隧道（PoC 实际使用）**：网关跑在已有 Entra 登录的机器上，经 chisel 反向隧道接入集群。

   ```bash
   # 运维机：网关只监听本机回环地址
   export FOUNDRY_ENDPOINT=https://<foundry-resource>.openai.azure.com FOUNDRY_DEPLOYMENT=<deployment>
   export AZURE_SUBSCRIPTION_ID=<foundry-subscription> GATEWAY_AZURE_CREDENTIAL=cli MODEL_BUDGET_USD=<hard-cap> GATEWAY_STATE_FILE=./gateway-spend.json
   aap gateway --config deploy/gateway/gateway.yaml --host 127.0.0.1 --port 8000 &
   kubectl apply -n aap -f deploy/k8s/tunnel.yaml
   kubectl port-forward -n aap deploy/model-gateway-tunnel 9000:8080 &
   chisel client --keepalive 25s http://127.0.0.1:9000 R:8000:127.0.0.1:8000
   ```

   隧道控制端口只能经 port-forward 访问；NetworkPolicy 只放行带 `app.kubernetes.io/part-of: aap` 标签的 Pod 访问 8000 端口。`GATEWAY_STATE_FILE` 让预算计数跨网关重启保留。port-forward 和 chisel 断线后需要循环重连，自行用 systemd 或 shell 循环守护。
3. **客户 LiteLLM**：见 [gateway/litellm.yaml](gateway/litellm.yaml)。LiteLLM 自己获取并刷新 Entra token（`enable_azure_ad_token_refresh`，凭据类型由 `AZURE_CREDENTIAL` 选择），没有 master key 时拒绝启动。

   ```bash
   printf '%s' "$LITELLM_KEY" | kubectl create secret generic model-gateway-key -n aap --from-file=api-key=/dev/stdin
   kubectl rollout restart -n aap deploy/aap-worker-agent deploy/aap-worker-eval
   ```

   把 Service `model-gateway` 指向 LiteLLM，或直接改 `MODEL_GATEWAY_BASE_URL`。LiteLLM 上必须有 `annotator-vlm`、`judge-llm` 两个别名。

压测和故障注入用 mock 后端：把 `aap-config` 里的 `MODEL_GATEWAY_BASE_URL` 改为 `http://model-gateway-mock:8000/v1`，然后重启 worker。

## 6. 数据准备

- **comma2k19**（MIT）：用 RayJob 在集群内直接按 HTTP Range 读公开 zip，不落地原始数据。

  ```bash
  envsubst '$AAP_IMAGE' < deploy/k8s/rayjob-prep.yaml | kubectl apply -n aap -f -
  ```

- **A2D2**（CC BY-ND 4.0）：原始数据需自行下载，再用 `aap prep --a2d2-root <dir> --name <manifest>` 转换。转换可以在集群外进行，结果写到 `AAP_DATA_ROOT` 下；也可以把 `bags/`、`index/` 目录打包，经 `kubectl exec -i` 灌进 io worker 写入存储。由 A2D2 派生的 bag、帧和标注受原许可约束，不要放进公开仓库。

产物为 `bags/`、`index/` 和 `manifests/<name>.txt`（每行一个 bag id），重复执行是幂等的。

## 7. 运行批次

```bash
X="kubectl exec -n aap deploy/aap-worker-io --"
$X aap submit --batch-id <batch> --manifest manifests/<name>.txt --recipe /app/recipes/scene-event-tagging
$X aap status --batch-id <batch>
$X aap report --batch-id <batch> --recipe-version <recipe-version>
kubectl port-forward -n aap svc/temporal-web 8080:8080      # Temporal UI
```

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
| ServiceAccount | [k8s/serviceaccount-azure.yaml](k8s/serviceaccount-azure.yaml) | 普通 ServiceAccount `aap`；去掉 Pod 上的 `azure.workload.identity/use` 标签（不带也无副作用） |
| 存储类 | `managed-csi-premium` | 本地 CSI（如 Ceph RBD、Longhorn），改 [k8s/postgres.yaml](k8s/postgres.yaml) |
| 节点选择 | `pool=platform` / `pool=work`，Spot 容忍 | 给节点打同样的 `pool` 标签；没有 Spot 时容忍项无害 |
| operator 节点 | `kubernetes.azure.com/mode: system` | 改 [helm/cnpg-values.yaml](helm/cnpg-values.yaml)、[helm/kuberay-values.yaml](helm/kuberay-values.yaml) 中的 nodeSelector |
| 模型网关 | Foundry（Entra） | 客户 LiteLLM 或 vLLM 等 OpenAI 兼容端点（§5.1） |
