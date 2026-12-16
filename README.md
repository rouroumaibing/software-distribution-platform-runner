# software-distribution-platform-runner
软件发布平台任务代理。技术栈：go、kubernetes Operator（kubebuilder / controller-runtime）。

## 本地开发 / 管理命令

管理命令入口为本仓 `Makefile`（`make <target>`，`make help` 可列出全部）；服务启停、清理的底层实现见 `hack/svc.sh`。**本仓自包含：所有命令只依赖仓内脚本（`hack/svc.sh`、`build/runner/build.sh`），不依赖仓库外的任何脚本。** 打包/部署形态说明：

- **构建产物统一落在 `output/` 下**（`make build` 的 `output/bin/runner`、`make package` 的 `output/{charts,images}/` 与交付包），清理即一条 `rm -rf output`；
- `package` 产物（交付包）默认版本 `26.12.0`、架构 `amd64`（命名规范见 docs 仓 `shared/VERSIONING.md`）；
- **起服务**：`make start-dev`（后台运行，pid 文件 + 进程组管理）→ `make stop-dev`；产出镜像 / 交付包用 `make package`；
- controller-gen 生成文件（`api/v1alpha1/zz_generated.deepcopy.go`、`config/crd/bases/*.yaml`）属构建/打包输入，**clean 不删、保留**；chart 的 `build/runner/charts/software-distribution-platform-runner/crds/*.yaml` 是这些生成物的部署副本，变更 API 类型后用 `make sync-crds` 同步、`make check-crds` 校验一致性。`config/rbac/` 目录当前仅存 `.gitkeep`（无 RBAC 清单，集群侧 RBAC 实际由 chart 承担），同样保留；同一规则的还有 hub 的 swaggo docs（`docs/{docs.go,swagger.json,swagger.yaml}`：已入库、clean 默认保留，见 hub README「swaggo API 文档」）。
- **外部主机部署形态**：集群外 runner 目标机自举走 `deploy/cloud-init-runner.yaml.tpl`（cloud-init 模板，由装机管线渲染 `join-bundle` 数据后注入 userdata）；设计/行为规格见 docs 仓 [`runner/features/target-bootstrap.md`](https://github.com/rouroumaibing/software-distribution-platform-docs/blob/main/runner/features/target-bootstrap.md)（权威决策见 [`shared/ADR-0002-runner-install-bootstrap.md`](https://github.com/rouroumaibing/software-distribution-platform-docs/blob/main/shared/ADR-0002-runner-install-bootstrap.md)）。

| make target | 作用 |
| --- | --- |
| `make build` | 编译二进制到 `output/bin/runner`（`go build ./cmd/runner`） |
| `make package` | 组件打包：交叉编译 → 运行时镜像 + docker save + charts → 交付包 `output/runner_<version>_<arch>_<北京时间秒级时间戳>.tar.gz`（如 `runner_26.12.0_amd64_20261130164426.tar.gz`；默认 x86，`make package VERSION=<v> ARCH=arm64` 或 `build/runner/build.sh [version] [--amd64|--arm64]` 指定架构） |
| `make sync-crds` | 把 `config/crd/bases/*.yaml` 复制到 chart 的 `crds/`，变更 API 类型后执行 |
| `make check-crds` | 校验 chart CRD 副本与生成物逐字一致，漂移则返回非零 |
| `make start-dev` | 启动本地开发服务（`hack/svc.sh start`：pid 文件 + 进程组管理，启动前自动清理旧实例；`go run ./cmd/runner`） |
| `make stop-dev` | 停止本地开发服务（`hack/svc.sh stop`，按 pid 文件 + 进程特征兜底清理） |
| `make clean` | **先停本地服务**，再删生成物（`output/ .run/ coverage/`、历史位置 `bin/`、仓根裸编译二进制、散落单文件），保留下载依赖与工具链、保留 controller-gen 生成文件 |
| `make clean NO_STOP=1` | 同上，但跳过停服务（CI / 无服务场景） |
| `make clean-deep` | 本仓彻底清理（删生成物，同 `clean`）；不删下载依赖/工具链，删除范围严格限定在本仓目录内（不触碰仓库外的共享资源）；同样保留 controller-gen 生成文件 |

## 镜像构建环境要求（containerd 路线）

构建工具链的版本要求见 docs 仓 [`shared/BUILD-TOOLCHAIN.md`](https://github.com/rouroumaibing/software-distribution-platform-docs/blob/main/shared/BUILD-TOOLCHAIN.md)。

## 行为要点（接入侧代理）

- **无入站 HTTP**：runner 出站回连 hub 的 WS 网关（`/gateway/ws`，一次性 `SDP_ENROLL_TOKEN` 首拨换发 per-target 凭据落盘，后续拨号走凭据文件，WS 凭据轮换帧自动续期——RUNNER-ENROLL-ONLY-2026-12-16），断线按指数退避重连；**D-01（resilient start）**：manager 启动失败按指数退避重试至多 10 次（1s 起、30s 封顶）才 fatal 退出（`cmd/runner/main.go` `maxManagerStartAttempts`），websocket 短暂断连绝不触发 manager 重建；仅当 manager 持续无法启动（如 CRD 被删、RBAC 被回收）才退出进入 CrashLoopBackOff。hub 后端为 TLS（`wss://`/`https://` 同端口 8080）：chart values 的 `hub.caSecretName`（默认 `hub-tls`）挂载 CA 后凭 `SSL_CERT_FILE` 建立信任；集群外 runner 把 `hub.gatewayUrl`/`hub.apiBaseUrl` 覆盖为网关对外地址（hub HTTPRoute 已含 `/gateway` 规则）。
- **自身不执行任务**：把 hub 下发的 spec 翻译成目标集群里的 K8s Job（`pkg/executor/job_builder.go`：EmptyDir 工作区 + main/release 容器跑脚本 / `helm upgrade --install` / `kubectl apply`）；只消费 hub 已鉴权下发的 spec，自身无授权逻辑（集群侧权限由 k8s RBAC 约束，见 docs 仓 runner Story §4.4）。
- **任务类型**：`Build` / `Test` / `Release` / `Approval`（`api/v1alpha1/pipelinerun_types.go` 枚举校验；controller 按类型分支 reconcile）。
- **回流（runner→hub）现状**：canary 权重快照（`Rollout.Status` → hub `rollout_runs` → `GET /releases?pipelineRunId`）与 agent 身份帧（`MessageAgentInfo` → `targets.agent_version`）均已闭环——云上 canary E2E（`e2e-canary.sh` PASS=9 FAIL=0）断言快照回流通过；TaskRun 产物回流为协议预留（`artifacts` 表已覆盖登记链路，不实现生产者）。权威设计见 docs 仓 [`shared/runner-reflux-spec.md`](https://github.com/rouroumaibing/software-distribution-platform-docs/blob/main/shared/runner-reflux-spec.md)，状态跟踪见 [`plans/STATUS.md` §2 #8/#16](https://github.com/rouroumaibing/software-distribution-platform-docs/blob/main/plans/STATUS.md)。

## 设计文档

本组件的设计文档（实现 Story、kubebuilder 安装、任务处理与 DAG 推进、授权边界等）统一存放在独立的 [`software-distribution-platform-docs`](https://github.com/rouroumaibing/software-distribution-platform-docs) 仓库（单一真源），本仓库只保留指针、不存放设计文档正文（避免双份权威与内容漂移）。

- 实现 Story：[`runner/STORY-runner-implementation.md`](https://github.com/rouroumaibing/software-distribution-platform-docs/blob/main/runner/STORY-runner-implementation.md)
- 跨组件对齐（整体目标 / 授权模型 G7 / 执行模型）：见 docs 仓库 [`README.md` §5](https://github.com/rouroumaibing/software-distribution-platform-docs/blob/main/README.md)

> 本仓库 `docs/design/README.md` 仅保留一个指针，指向上述统一文档库；设计文档的修改请在 docs 仓库进行。
