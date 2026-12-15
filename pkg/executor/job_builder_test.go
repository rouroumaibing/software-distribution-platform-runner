package executor

import (
	"strings"
	"testing"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func envOf(c corev1.Container) map[string]string {
	m := make(map[string]string, len(c.Env))
	for _, e := range c.Env {
		m[e.Name] = e.Value
	}
	return m
}

// 制品上传契约（object-storage-switch.md §8）：JobBuilder 必须把 hub 侧
// run 行 ID 注入 main 容器 env，任务脚本据此调 run 作用域流式上传端点；
// 归属解析在 hub 服务端，脚本不携带租户上下文。
func TestMainContainerInjectsRunIDAndBaseURL(t *testing.T) {
	b := NewJobBuilder()
	b.HubBaseURL = "https://hub.sdp-workflow.svc:8080"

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
	if got := env["SDP_HUB_BASE_URL"]; got != b.HubBaseURL {
		t.Fatalf("SDP_HUB_BASE_URL = %q, want %q", got, b.HubBaseURL)
	}
}

// runner-auth.md §3：per-run 机器 token（SDP_RUN_TOKEN）必须注入 main 与
// consume 两个容器；hub 未装配（空 HubRunToken）时不注入空值。
func TestRunTokenInjectedIntoJobContainers(t *testing.T) {
	b := NewJobBuilder()
	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "build",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "builder:1",
			HubRunID:       "run-id",
			HubRunToken:    "sdp_run_eyJhbGciOiJIUzI1NiJ9.f.sig",
			Consumes:       []string{"artifacts/ab/app.tar.gz"},
		},
	}
	job := b.Build(tr)
	mainEnv := envOf(job.Spec.Template.Spec.Containers[0])
	if got := mainEnv["SDP_RUN_TOKEN"]; got != tr.Spec.HubRunToken {
		t.Fatalf("main SDP_RUN_TOKEN = %q, want the per-run token", got)
	}
	inits := job.Spec.Template.Spec.InitContainers
	if len(inits) == 0 || inits[0].Name != "fetch-artifacts" {
		t.Fatalf("fetch-artifacts init container missing: %+v", inits)
	}
	initEnv := envOf(inits[0])
	if got := initEnv["SDP_RUN_TOKEN"]; got != tr.Spec.HubRunToken {
		t.Fatalf("consume SDP_RUN_TOKEN = %q, want the per-run token", got)
	}
	if got := initEnv["SDP_RUN_ID"]; got != tr.Spec.HubRunID {
		t.Fatalf("consume SDP_RUN_ID = %q, want %q", got, tr.Spec.HubRunID)
	}
	// 脚本侧契约：bearer 只取 SDP_RUN_TOKEN（#29-R1 退役共享 SDP_HUB_TOKEN，
	// 脚本不得再回退），请求体带 runId。
	script := inits[0].Command[2]
	if !strings.Contains(script, "SDP_RUN_TOKEN") {
		t.Fatalf("consume script must use SDP_RUN_TOKEN as its bearer:\n%s", script)
	}
	if strings.Contains(script, "SDP_HUB_TOKEN") {
		t.Fatalf("consume script must not reference the retired SDP_HUB_TOKEN:\n%s", script)
	}
	if !strings.Contains(script, `runId`) {
		t.Fatalf("consume script must send runId in the signing request body:\n%s", script)
	}

	// hub 未装配 token：main 与 consume 都不得出现空 SDP_RUN_TOKEN。
	bare := NewJobBuilder()
	bareEnv := envOf(bare.Build(&sdpv1alpha1.TaskRun{Spec: sdpv1alpha1.TaskRunSpec{
		PipelineRunRef: "pr-1", TaskName: "build", Type: sdpv1alpha1.TaskTypeBuild,
		Image: "builder:1", HubRunID: "run-id",
		Consumes: []string{"artifacts/ab/app.tar.gz"},
	}}).Spec.Template.Spec.Containers[0])
	if _, ok := bareEnv["SDP_RUN_TOKEN"]; ok {
		t.Fatalf("empty SDP_RUN_TOKEN must not be injected")
	}
}

// #29-R1 退役钉死：SDP_HUB_TOKEN 不再注入任何任务容器（main + consume），
// 机器身份只走 per-run SDP_RUN_TOKEN；共享 token 桥的 bearer 缺口由 hub 侧
// 响应级弃用信号（W）与 census 退出码门兜住。
func TestHubTokenRetiredFromJobContainers(t *testing.T) {
	b := NewJobBuilder()
	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "build",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "builder:1",
			HubRunID:       "run-id",
			Consumes:       []string{"artifacts/ab/app.tar.gz"},
		},
	}
	job := b.Build(tr)
	for _, c := range append([]corev1.Container{job.Spec.Template.Spec.Containers[0]},
		job.Spec.Template.Spec.InitContainers...) {
		if _, ok := envOf(c)["SDP_HUB_TOKEN"]; ok {
			t.Fatalf("retired SDP_HUB_TOKEN injected into container %q", c.Name)
		}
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

// O-31：非特权任务容器默认安全上下文——no-new-privs、drop ALL（保留
// NET_BIND_SERVICE）、seccomp RuntimeDefault；RunAsNonRoot 刻意不强制
// （主流任务镜像以 root 运行，强制即开箱即败）。
func TestNonPrivilegedTaskHardenedByDefault(t *testing.T) {
	b := NewJobBuilder()
	b.DefaultTaskResources = executorDefaultsForTest()
	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "build",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "builder:1",
		},
	}
	job := b.Build(tr)
	main := job.Spec.Template.Spec.Containers[0]

	sc := main.SecurityContext
	if sc == nil {
		t.Fatalf("non-privileged task container has no SecurityContext")
	}
	if sc.Privileged != nil && *sc.Privileged {
		t.Fatalf("non-privileged task container must not be privileged")
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Fatalf("AllowPrivilegeEscalation must be false by default")
	}
	if sc.Capabilities == nil || len(sc.Capabilities.Drop) == 0 || sc.Capabilities.Drop[0] != "ALL" {
		t.Fatalf("capabilities must drop ALL, got %+v", sc.Capabilities)
	}
	if sc.Capabilities == nil || len(sc.Capabilities.Add) != 1 || sc.Capabilities.Add[0] != "NET_BIND_SERVICE" {
		t.Fatalf("NET_BIND_SERVICE must be the only added capability, got %+v", sc.Capabilities)
	}
	if sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("seccomp profile must be RuntimeDefault, got %+v", sc.SeccompProfile)
	}
	// init 容器同为平台自有镜像，加固必须同步覆盖
	if len(job.Spec.Template.Spec.InitContainers) > 0 {
		for _, ic := range job.Spec.Template.Spec.InitContainers {
			if ic.SecurityContext == nil || ic.SecurityContext.AllowPrivilegeEscalation == nil {
				t.Fatalf("init container %q not hardened", ic.Name)
			}
		}
	}
	// 平台默认资源兜底：spec 未声明 requests/limits 时注入
	if main.Resources.Requests == nil || main.Resources.Requests.Cpu().String() != "100m" {
		t.Fatalf("default cpu request not applied, got %+v", main.Resources.Requests)
	}
	if main.Resources.Limits == nil || main.Resources.Limits.Memory().String() != "2Gi" {
		t.Fatalf("default memory limit not applied, got %+v", main.Resources.Limits)
	}
}

// O-31：privileged 任务（dind/cind 构建，G-4）保持裸 privileged 上下文，
// 加固默认值不得叠加成矛盾规格。
func TestPrivilegedTaskKeepsPrivilegedContext(t *testing.T) {
	b := NewJobBuilder()
	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "build-image",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "dind:1",
			Privileged:     true,
		},
	}
	sc := b.Build(tr).Spec.Template.Spec.Containers[0].SecurityContext
	if sc == nil || sc.Privileged == nil || !*sc.Privileged {
		t.Fatalf("privileged task container lost its privileged context: %+v", sc)
	}
	if sc.AllowPrivilegeEscalation != nil {
		t.Fatalf("privileged context must stay bare, got AllowPrivilegeEscalation=%v", *sc.AllowPrivilegeEscalation)
	}
}

// O-31：SDP_TASK_HARDEN=false（HardenTaskContainers=false）回退旧行为——
// 非特权容器无 SecurityContext。
func TestHardeningOffPreservesLegacyBehavior(t *testing.T) {
	b := NewJobBuilder()
	b.HardenTaskContainers = false
	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "build",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "builder:1",
		},
	}
	if sc := b.Build(tr).Spec.Template.Spec.Containers[0].SecurityContext; sc != nil {
		t.Fatalf("hardening off must leave SecurityContext nil, got %+v", sc)
	}
}

// O-31：任务 spec 自带 requests 时原样保留（不做逐键混合——声明了部分
// requests 视为任务清楚自己的体量）；自带 limits 为空时平台默认补位。
func TestSpecResourcesWinOverDefaults(t *testing.T) {
	b := NewJobBuilder()
	b.DefaultTaskResources = executorDefaultsForTest()
	tr := &sdpv1alpha1.TaskRun{
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef: "pr-1",
			TaskName:       "build",
			Type:           sdpv1alpha1.TaskTypeBuild,
			Image:          "builder:1",
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("500m"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
			},
		},
	}
	res := b.Build(tr).Spec.Template.Spec.Containers[0].Resources
	if res.Requests.Cpu().String() != "500m" || res.Requests.Memory().String() != "512Mi" {
		t.Fatalf("spec requests must win verbatim, got %+v", res.Requests)
	}
	if res.Limits == nil || res.Limits.Memory().String() != "2Gi" {
		t.Fatalf("default limits must fill unset slots, got %+v", res.Limits)
	}
}

// O-31：非法 quantity 值降级为"无默认"而不是构造坏 Job。
func TestParseDefaultTaskResourcesDegrades(t *testing.T) {
	if got := ParseDefaultTaskResources("bogus-cpu", "128Mi", "2", "2Gi"); got != nil {
		t.Fatalf("invalid request quantity must degrade to nil, got %+v", got)
	}
	got := ParseDefaultTaskResources("", "", "2", "2Gi")
	if got == nil || len(got.Requests) != 0 || got.Limits.Cpu().String() != "2" {
		t.Fatalf("limits-only defaults must survive, got %+v", got)
	}
}

func executorDefaultsForTest() *corev1.ResourceRequirements {
	return &corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("128Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		},
	}
}
