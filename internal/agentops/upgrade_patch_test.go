package agentops

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	runnerapi "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// BuildUpgradePatch 是自升级的纯函数外壳（INSTALL-UPGRADE-EXECUTOR-DESIGN
// §4.1）：strategic merge patch 体可离线断言，无需集群。
func TestBuildUpgradePatch(t *testing.T) {
	p := &runnerapi.AgentOpDispatchPayload{
		OpID:     "aaaaaaaa-bbbb-cccc-dddd-eeeeffff0000",
		TargetID: "target-1",
		OpType:   runnerapi.AgentOpTypeUpgrade,
		Detail:   "v0.0.2",
	}
	opts := upgradeOpts{
		Namespace:  "sdp-workflow",
		Deployment: "runner",
		Container:  "container-1",
		NewImage:   "harbor.sdpworkflow.com/sdp/software-distribution-platform-runner",
	}
	body, err := BuildUpgradePatch(p, opts)
	if err != nil {
		t.Fatalf("BuildUpgradePatch: %v", err)
	}
	var decoded struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Name  string `json:"name"`
						Image string `json:"image"`
					} `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("patch body is not valid JSON: %v", err)
	}
	containers := decoded.Spec.Template.Spec.Containers
	if len(containers) != 1 {
		t.Fatalf("patch carries %d containers, want 1", len(containers))
	}
	if containers[0].Name != "container-1" {
		t.Errorf("container name = %q, want container-1", containers[0].Name)
	}
	wantImage := "harbor.sdpworkflow.com/sdp/software-distribution-platform-runner:v0.0.2"
	if containers[0].Image != wantImage {
		t.Errorf("image = %q, want %q", containers[0].Image, wantImage)
	}
}

func TestBuildUpgradePatchDefaultsToRunnerImageName(t *testing.T) {
	if !strings.HasPrefix(DefaultRunnerImageName, "harbor.sdpworkflow.com/sdp/") {
		t.Fatalf("runner image %q must live in the harbor sdp project (#22① 命名约定)", DefaultRunnerImageName)
	}
}

// SelfUpgradeDisabled=true 时 upgrade op 必须显式回 failed（chart
// runner.selfUpgrade.enabled=false 的运行时语义），而不是静默忽略或靠
// in-cluster 兜底执行 —— hub 发起方要能立即知道该 target 不支持自我替换。
func TestExecuteUpgradeDisabledReportsFailed(t *testing.T) {
	h := &Handler{SelfUpgradeDisabled: true}
	var status, msg string
	h.executeUpgrade(
		runnerapi.AgentOpDispatchPayload{OpID: "op-1", OpType: runnerapi.AgentOpTypeUpgrade, Detail: "v0.0.2"},
		func(s, m string) { status, msg = s, m },
		func(string, string) { t.Error("no chunk should be streamed when disabled") },
	)
	if status != runnerapi.AgentOpStatusFailed {
		t.Errorf("status = %q, want %q", status, runnerapi.AgentOpStatusFailed)
	}
	if !strings.Contains(msg, "disabled") {
		t.Errorf("message = %q, want mention of disabled", msg)
	}
}

// 优雅退出（runner/features/graceful-shutdown.md）：在跑 op 收尾后才返回。
// fake sender 记录全部上报；Handle 起的 exec goroutine 在 Clientset=nil 下
// 立即走到 failed 上报（无集群凭据），Shutdown 必须等到它落地才返回。
type recordingSender struct {
	sent []runnerapi.AgentOpStatusPayload
}

func (r *recordingSender) Send(t runnerapi.MessageType, payload any) error {
	if sp, ok := payload.(runnerapi.AgentOpStatusPayload); ok {
		r.sent = append(r.sent, sp)
	}
	return nil
}

func TestShutdownWaitsForInFlightOpTerminalReport(t *testing.T) {
	sender := &recordingSender{}
	h := &Handler{Conn: sender}
	if err := h.Handle([]byte(`{"opID":"op-1","targetID":"t1","opType":"exec","detail":"echo hi"}`)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	h.Shutdown(2 * time.Second)

	found := false
	for _, sp := range sender.sent {
		if sp.OpID == "op-1" && sp.Status == runnerapi.AgentOpStatusFailed {
			found = true
		}
	}
	if !found {
		t.Fatalf("in-flight op must reach a terminal report before Shutdown returns, sent: %+v", sender.sent)
	}
}

// 退出期到达的新 op 必须显式 failed（"runner is shutting down"），不静默吞——
// 静默丢弃会让 hub 台账把 op 永挂 queued/running 直到 sweep 兜底。
func TestShutdownRejectsNewOps(t *testing.T) {
	sender := &recordingSender{}
	h := &Handler{Conn: sender}
	h.Shutdown(0) // 立即置旗标（无在跑 op，窗口零等待）
	if err := h.Handle([]byte(`{"opID":"op-2","targetID":"t1","opType":"exec","detail":"echo hi"}`)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(sender.sent) != 1 {
		t.Fatalf("expected exactly one rejection report, got %+v", sender.sent)
	}
	if sender.sent[0].OpID != "op-2" || sender.sent[0].Status != runnerapi.AgentOpStatusFailed ||
		!strings.Contains(sender.sent[0].Message, "shutting down") {
		t.Fatalf("rejection report = %+v, want failed with shutting-down message", sender.sent[0])
	}
}
