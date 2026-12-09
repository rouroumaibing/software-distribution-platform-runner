# Runner 仓 AI 约定

## 事实源与契约（硬性）

- `api/v1alpha1` 是 hub↔runner wire 协议的**单一真源**。改协议先改本包，再让 hub 原样镜像 JSON tag / 常量值到其 `internal/runnerproto/` 快照；兼容策略只增不改，枚举字符串值持久化在 hub DB 中不可变。
- hub 侧有设计允许的单向不对称：部分 runner CRD spec 字段（如 `PipelineRunSpec.HubRunID`、`RolloutSpec.DesiredAction*`）由 runner 的 dispatch handler 从其他 wire payload 值本地填充，hub 不序列化；登记在 hub 的 `hack/protocol-contract/main.go` 白名单。新增字段若不属于此类，必须同步 hub 快照。
- `config/crd/bases/*.yaml` 与 chart 内 CRD 副本由 controller-gen 生成且已入库；改 CRD 后跑 `make sync-crds`，`make check-crds` 校验两处一致（CI gate）。

## 两套 gate 与适用时机（硬性）

| 改什么 | 走哪套 | gate |
| --- | --- | --- |
| 契约 / 协议 / CRD 生成物 | 契约 gate（本文件上文） | `make check-crds`、`python sdp-docs/shared/governance/sync.py --check --repo runner --docs-root sdp-docs --workspace .` |
| AI 行为 / 验证举证 / 红线 | harness 审计（governance/） | `governance/redlines.yaml` 的机器判据；审计建议走 miss-log 回流，本人不自评风险、不改红线 |

- harness redlines 的**同构键**（forbidden_words / ai_writable_paths / thresholds / protected_paths）权威在 docs 仓 `shared/governance/redlines.base.yaml`；本仓 `governance/redlines.yaml` 的 `@sdp-governance BEGIN/END` 块由生成器写入，**不要手改**（CI 会 FAIL）。改同构键先改 base 再跑生成器。
- 仓特化键（risk_patterns / review_required_paths / static_risk_allowlist）在本仓维护。
- 契约 gate 漏检写进本仓 `governance/miss-log.md` 走漏检回流，不要只在聊天里提。

## 提交前 gate

完整 gate：`go vet ./... && go build ./... && go test ./... && make check-crds && python sdp-docs/shared/governance/sync.py --check --repo runner --docs-root sdp-docs --workspace .`

- hub CI 按 hub 仓 `hack/protocol-contract/runner.pin` 指定的 commit 检出本仓（不跟随 main），再跑 `go run ./hack/protocol-contract` 逐字段比对 `api/v1alpha1` 与 hub 快照。配套改动顺序：本仓 wire 变更先合入 → hub 在同一 commit 内更新 pin + 快照 → hub CI 按新 pin 检出并对账；只改本仓而 hub 未跟进时，hub CI 仍按旧 pin 通过，属预期（对账绑定的是 pin 版本，不是本仓 main）。

## 正文与指路

- 设计文档：docs 仓 `runner/index.md`、`shared/runner-reflux-spec.md`（runner 为发送端权威）。
- 本文件只写 why 与指路，不复制任何枚举或字段清单。
