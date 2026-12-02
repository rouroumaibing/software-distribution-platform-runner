package executor

import (
	"strings"
	"testing"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

func envOf(c corev1.Container) map[string]string {
	m := make(map[string]string, len(c.Env))
	for _, e := range c.Env {
		m[e.Name] = e.Value
	}
	return m
}

// 制品上传契约（object-storage-switch.md §8）：JobBuilder 必须把 hub 侧
// run 行 ID 与 API token 注入 main 容器 env，任务脚本据此调 run 作用域
// 流式上传端点；归属解析在 hub 服务端，脚本不携带租户上下文。
func TestMainContainerInjectsRunIDAndToken(t *testing.T) {
	b := NewJobBuilder()
	b.HubBaseURL = "https://hub.sdp-workflow.svc:8080"
	b.HubAPIToken = "tok-123"

	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "build",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "builder:1",
			HubRunID:       "0198a7b6-cd12-7456-9abc-def012345678",
		},
	}
	job := b.Build(tr)
	main := job.Spec.Template.Spec.Containers[0]
	env := envOf(main)

	if got := env["SDP_RUN_ID"]; got != tr.Spec.HubRunID {
		t.Fatalf("SDP_RUN_ID = %q, want %q", got, tr.Spec.HubRunID)
	}
	if got := env["SDP_HUB_TOKEN"]; got != "tok-123" {
		t.Fatalf("SDP_HUB_TOKEN = %q, want the configured API token", got)
	}
	if got := env["SDP_HUB_BASE_URL"]; got != b.HubBaseURL {
		t.Fatalf("SDP_HUB_BASE_URL = %q, want %q", got, b.HubBaseURL)
	}
}

// auth 关闭（无 token）时不得注入空 SDP_HUB_TOKEN：脚本侧 [ -n ] 分支
// 依赖"缺失 = 未配置"的语义，空串会把 curl 引到 401。
func TestMainContainerOmitsEmptyToken(t *testing.T) {
	b := NewJobBuilder()
	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "build",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "builder:1",
			HubRunID:       "run-id",
		},
	}
	env := envOf(b.Build(tr).Spec.Template.Spec.Containers[0])
	if _, ok := env["SDP_HUB_TOKEN"]; ok {
		t.Fatalf("SDP_HUB_TOKEN injected without HubAPIToken configured")
	}
}

// consume 通道（G-6 下载）过渡期保留：fetch-artifacts init 容器必须仍在，
// 且走 storage-url 签名下载（而非 run 作用域端点——跨任务 consume 的 key
// 不绑定当前 run 的归属解析）。
func TestConsumeContainerKeepsStorageURLDownload(t *testing.T) {
	b := NewJobBuilder()
	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "package",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "builder:1",
			HubRunID:       "run-id",
			Consumes:       []string{"artifacts/ab/app.tar.gz"},
		},
	}
	job := b.Build(tr)
	inits := job.Spec.Template.Spec.InitContainers
	if len(inits) != 1 || inits[0].Name != "fetch-artifacts" {
		t.Fatalf("init containers = %+v, want exactly fetch-artifacts", inits)
	}
	if !strings.Contains(inits[0].Command[2], "/artifacts/storage-url") {
		t.Fatalf("consume script no longer calls storage-url:\n%s", inits[0].Command[2])
	}
	if !strings.Contains(inits[0].Command[2], "curl -fsSL -o") {
		t.Fatalf("consume script must download the signed URL to a file:\n%s", inits[0].Command[2])
	}
}
