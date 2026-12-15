// Package executor turns a TaskRunSpec into a concrete Kubernetes Job —
// this is where the design discussed for script-based task execution
// (git checkout + artifact download as init containers, `sh {ScriptPath}
// {ScriptArgs...}` as the main container) actually gets built.
//
// 2026-09-26 E2E 补齐批次：
//   - G-5（runner 半边）：run params 注入为容器 env（裸 $KEY 引用）；
//     hub 半边在触发时做 ${KEY} 文本替换，两者互补。
//   - G-6：consume init 容器真实化 —— 调 hub `POST /artifacts/storage-url`
//     签发 GET URL 并下载到 workspace（此前只 echo 占位）。
//   - G-7：四个默认 job 镜像全部可经 JobBuilder 字段 / runner env 覆盖
//     （受限 registry 环境开箱即败 → 换成私有 mirror 镜像即可）。
//   - G-4：Privileged 任务容器以 privileged=true 运行（dind/cind 构建镜像）。
package executor

import (
	"fmt"
	"regexp"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

const workspaceMountPath = "/workspace"

// standard images used for the plumbing init containers; overridable via
// JobBuilder fields (wired from SDP_JOB_IMAGE_* env in cmd/runner/main.go)
// so a self-hosted registry mirror can be swapped in without touching call
// sites (G-7).
const (
	// DefaultGitImage / DefaultArtifactImage / DefaultHelmImage /
	// DefaultKubectlImage are exported so cmd/runner can wire env overrides
	// without this package importing os (G-7: all four are overridable via
	// SDP_JOB_IMAGE_* runner env).
	//
	// Job 镜像统一为 runner 自身镜像（ubuntu 基座 + 内置 shell/kubectl/helm/git/
	// curl，见 build/runner/images/Dockerfile）：实际生效值由 chart 注入——
	// deployment-runner 模板 default 取 image.imageAddr，随不可变 tag 走，目标
	// 集群上 runner pod 已拉过同镜像，Job 启动零拉取。以下常量仅为环境未注入
	// SDP_JOB_IMAGE_* 时的编译期兜底，与 chart 约定脱钩时以 chart 为准。
	// 离线/受限 registry 环境仍可用 SDP_JOB_IMAGE_* 覆盖（G-7 语义不变）。
	DefaultGitImage      = "harbor.sdpworkflow.com/sdp/git:2.45.2"
	DefaultArtifactImage = "harbor.sdpworkflow.com/sdp/curl:8.8.0" // G-6：consume 需要 curl + sh

	// helm/kubectl 为 runner 镜像内置的官方二进制（见 images/Dockerfile 构建参数）。
	DefaultHelmImage    = "harbor.sdpworkflow.com/sdp/helm:3.14.4"
	DefaultKubectlImage = "harbor.sdpworkflow.com/sdp/kubectl:1.30"
)

// reservedEnv is the denylist for plain-name param → env injection (G-5):
// a user param named PATH/HOME/LD_PRELOAD would break or escalate inside the
// task container, so those names are skipped (use ${KEY} hub substitution or
// a prefixed name instead).
var reservedEnv = map[string]bool{
	"PATH": true, "HOME": true, "SHELL": true, "PWD": true, "IFS": true,
	"LD_PRELOAD": true, "LD_LIBRARY_PATH": true, "PYTHONPATH": true,
	"KUBERNETES_SERVICE_HOST": true, "KUBERNETES_SERVICE_PORT": true,
}

var envNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// JobBuilder assembles the batchv1.Job for a single TaskRun. Kept as a
// struct (not a bare function) so cluster-specific defaults — registry
// mirrors, default resource limits — can be set once at startup and reused
// across every Build call.
type JobBuilder struct {
	GitImage      string
	ArtifactImage string
	HelmImage     string
	KubectlImage  string
	// HubBaseURL is the hub API base reachable from job pods (e.g.
	// https://hub.sdp-workflow.svc:8080). Required for artifact upload
	// (archive scripts call the hub themselves) and consume downloads.
	HubBaseURL string
	// HubAPIToken is an optional bearer token for hub API calls from job
	// containers; empty is fine when the hub runs with auth disabled.
	HubAPIToken string
	// HubCABundle is the hub TLS CA (PEM). Non-empty: the TaskRun controller
	// syncs it as a sdp-hub-ca ConfigMap in the job namespace and job pods
	// mount it with SSL_CERT_FILE so curl-based hub calls trust the
	// self-signed backend. Empty (real PKI): no mount, system trust pool.
	HubCABundle string
	// HardenTaskContainers (O-31): non-privileged task/init containers get a
	// default SecurityContext (seccomp RuntimeDefault, no privilege
	// escalation, ALL capabilities dropped except NET_BIND_SERVICE).
	// Privileged containers keep the bare privileged=true context (G-4
	// dind/cind builds). Wired from SDP_TASK_HARDEN (default on).
	HardenTaskContainers bool
	// DefaultTaskResources (O-31): platform-default requests/limits applied
	// when a TaskRun spec leaves them unset — without this a single task can
	// starve the whole node. Spec-provided values always win; nil disables.
	// Wired from SDP_TASK_*_REQUEST / SDP_TASK_*_LIMIT via
	// ParseDefaultTaskResources.
	DefaultTaskResources *corev1.ResourceRequirements
}

// ParseDefaultTaskResources builds the platform-default task Resources from
// runner env values. Empty or unparsable quantities are skipped (that
// request/limit stays absent rather than zeroing the container out), so a
// bad env value degrades to "no default" instead of a broken Job.
func ParseDefaultTaskResources(cpuReq, memReq, cpuLimit, memLimit string) *corev1.ResourceRequirements {
	req, err1 := parseQuantityPair(cpuReq, memReq)
	lim, err2 := parseQuantityPair(cpuLimit, memLimit)
	if err1 != nil || (len(req) == 0 && err2 != nil && len(lim) == 0) {
		return nil
	}
	if len(req) == 0 && len(lim) == 0 {
		return nil
	}
	return &corev1.ResourceRequirements{Requests: req, Limits: lim}
}

func parseQuantityPair(cpu, mem string) (corev1.ResourceList, error) {
	out := corev1.ResourceList{}
	for name, v := range map[corev1.ResourceName]string{
		corev1.ResourceCPU:    cpu,
		corev1.ResourceMemory: mem,
	} {
		if v == "" {
			continue
		}
		q, err := resource.ParseQuantity(v)
		if err != nil {
			return nil, err
		}
		out[name] = q
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func NewJobBuilder() *JobBuilder {
	return &JobBuilder{
		GitImage:             DefaultGitImage,
		ArtifactImage:        DefaultArtifactImage,
		HelmImage:            DefaultHelmImage,
		KubectlImage:         DefaultKubectlImage,
		HardenTaskContainers: true,
	}
}

// Hub TLS CA propagation constants: the TaskRun controller syncs the runner's
// CA bundle into the job namespace as this ConfigMap; job pods mount it and
// get SSL_CERT_FILE so curl-based hub calls (artifact upload/download) trust
// the hub backend's self-signed TLS without any script changes.
const (
	HubCAConfigMapName = "sdp-hub-ca"
	hubCAVolumeName    = "hub-ca"
	hubCAMountPath     = "/etc/sdp-hub-ca"
	HubCAKey           = "ca.crt"
	hubCACertFile      = hubCAMountPath + "/" + HubCAKey
)

// Build constructs the Job for tr. Callers are expected to
// controllerutil.SetControllerReference(tr, job, scheme) themselves so
// garbage collection is wired up — this package only knows about Jobs,
// not about the TaskRun controller's ownership bookkeeping.
func (b *JobBuilder) Build(tr *sdpv1alpha1.TaskRun) *batchv1.Job {
	var initContainers []corev1.Container

	if tr.Spec.Repo != nil {
		initContainers = append(initContainers, b.checkoutContainer(tr.Spec.Repo))
	}
	if len(tr.Spec.Consumes) > 0 {
		initContainers = append(initContainers, b.consumeContainer(tr))
	}

	// A Release task with a canary sub-spec is owned by the Rollout
	// controller instead of a Job, so this builder never sees it. A plain
	// (non-canary) Release applies its chart/manifest via a Job, exactly
	// like a Build task — only the container command differs.
	var main corev1.Container
	if tr.Spec.Type == sdpv1alpha1.TaskTypeRelease && tr.Spec.RolloutSpec == nil {
		main = b.releaseContainer(tr)
	} else {
		main = b.mainContainer(tr)
	}

	// hub TLS CA: mount into every hub-calling container (consume downloads
	// + main-container upload scripts).
	var caVolumes []corev1.Volume
	if b.HubCABundle != "" {
		caVolumes = append(caVolumes, corev1.Volume{
			Name: hubCAVolumeName,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: HubCAConfigMapName},
					Items:                []corev1.KeyToPath{{Key: HubCAKey, Path: HubCAKey}},
				},
			},
		})
		caMount := corev1.VolumeMount{Name: hubCAVolumeName, MountPath: hubCAMountPath, ReadOnly: true}
		caEnv := corev1.EnvVar{Name: "SSL_CERT_FILE", Value: hubCACertFile}
		for i := range initContainers {
			if initContainers[i].Name == "fetch-artifacts" {
				initContainers[i].VolumeMounts = append(initContainers[i].VolumeMounts, caMount)
				initContainers[i].Env = append(initContainers[i].Env, caEnv)
			}
		}
		main.VolumeMounts = append(main.VolumeMounts, caMount)
		main.Env = append(main.Env, caEnv)
	}

	// O-31：init 容器是平台自有镜像（git/curl/sh），非特权加固零破坏成本；
	// main/release 容器的默认值在 applyTaskDefaults 统一施加。
	for i := range initContainers {
		if b.HardenTaskContainers {
			initContainers[i].SecurityContext = defaultSecurityContext(false)
		}
	}
	b.applyTaskDefaults(&main, tr.Spec.Privileged)

	backoffLimit := int32(0) // 重试由 TaskRun 控制器基于 RetryPolicy 重新创建 Job 决定,不用 Job 自带的重试

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			// Job 名带 attempt 后缀：TaskRun 重试时 RetryCount>0，每个 attempt
			// 的 Job 名唯一。固定名会撞上一个仍在 Terminating 的旧 Job（Create
			// 命中 AlreadyExists，JobRef 指向一个即将消失的对象）。
			Name:      jobName(tr),
			Namespace: tr.Spec.Namespace,
			Labels: map[string]string{
				"sdp.io/pipeline-run": tr.Spec.PipelineRunRef,
				"sdp.io/task-run":     tr.Name,
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit: &backoffLimit,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy:      corev1.RestartPolicyNever,
					ServiceAccountName: tr.Spec.ServiceAccountName,
					InitContainers:     initContainers,
					Containers:         []corev1.Container{main},
					Volumes:            append([]corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}, caVolumes...),
				},
			},
		},
	}

	if tr.Spec.TimeoutSeconds > 0 {
		job.Spec.ActiveDeadlineSeconds = &tr.Spec.TimeoutSeconds
	}

	return job
}

// jobName derives the Job name for a TaskRun. The first attempt uses the
// plain taskrun-<TaskRun> name; each retry appends the RetryCount so the
// rebuilt Job never collides with the previous attempt's Job still going
// through Terminating.
func jobName(tr *sdpv1alpha1.TaskRun) string {
	if tr.Status.RetryCount > 0 {
		return fmt.Sprintf("taskrun-%s-r%d", tr.Name, tr.Status.RetryCount)
	}
	return "taskrun-" + tr.Name
}

// checkoutContainer clones Repo.URL@Repo.Ref into the shared workspace
// volume. Private repos: SecretRef names a Secret already present in the
// target namespace, mounted read-only and referenced via GIT_ASKPASS —
// the runner never receives raw credentials from the hub over the wire.
func (b *JobBuilder) checkoutContainer(repo *sdpv1alpha1.RepoSource) corev1.Container {
	c := corev1.Container{
		Name:  "checkout",
		Image: b.GitImage,
		Command: []string{
			"sh", "-c",
			`git clone "$REPO_URL" "$WORKSPACE" && cd "$WORKSPACE" && git checkout "$REPO_REF"`,
		},
		Env: []corev1.EnvVar{
			{Name: "REPO_URL", Value: repo.URL},
			{Name: "REPO_REF", Value: repo.Ref},
			{Name: "WORKSPACE", Value: workspaceMountPath},
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "workspace", MountPath: workspaceMountPath},
		},
	}
	if repo.SecretRef != "" {
		c.EnvFrom = []corev1.EnvFromSource{
			{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: repo.SecretRef}}},
		}
	}
	return c
}

// consumeFetchScript downloads every key in $ARTIFACT_KEYS (comma-separated)
// into $SDP_ARTIFACT_DIR via the hub's signed storage-URL endpoint (G-6).
// runner-auth.md §4：runId（SDP_RUN_ID）随请求体声明身份，SDP_RUN_TOKEN
// （per-run 机器 token）优先于共享 SDP_HUB_TOKEN。Consumed with a
// curl-capable image (default curlimages/curl).
const consumeFetchScript = `set -e
mkdir -p "$SDP_ARTIFACT_DIR"
OLDIFS="$IFS"; IFS=','
for key in $ARTIFACT_KEYS; do
  IFS="$OLDIFS"
  [ -n "$key" ] || continue
  TOKEN=""
  if [ -n "$SDP_RUN_TOKEN" ]; then
    TOKEN="$SDP_RUN_TOKEN"
  elif [ -n "$SDP_HUB_TOKEN" ]; then
    TOKEN="$SDP_HUB_TOKEN"
  fi
  BODY="{\"key\":\"$key\"}"
  if [ -n "$SDP_RUN_ID" ]; then
    BODY="{\"key\":\"$key\",\"runId\":\"$SDP_RUN_ID\"}"
  fi
  if [ -n "$TOKEN" ]; then
    RESP=$(curl -sf -X POST "$SDP_HUB_BASE_URL/api/v1/artifacts/storage-url" \
      -H "Content-Type: application/json" \
      -H "Authorization: Bearer $TOKEN" \
      -d "$BODY")
  else
    RESP=$(curl -sf -X POST "$SDP_HUB_BASE_URL/api/v1/artifacts/storage-url" \
      -H "Content-Type: application/json" \
      -d "$BODY")
  fi
  [ -n "$RESP" ] || { echo "storage-url request failed for $key" >&2; exit 1; }
  URL=$(printf '%s' "$RESP" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p')
  [ -n "$URL" ] || { echo "no url in response for $key: $RESP" >&2; exit 1; }
  OUT="$SDP_ARTIFACT_DIR/$(basename "$key")"
  curl -fsSL -o "$OUT" "$URL" || { echo "download failed for $key" >&2; exit 1; }
  echo "fetched $key -> $OUT ($(wc -c < "$OUT") bytes)"
done
`

// consumeContainer downloads every artifact key in Consumes from the object
// store into the workspace, so the main container can read them as plain
// local files (G-6: was an echo placeholder).
func (b *JobBuilder) consumeContainer(tr *sdpv1alpha1.TaskRun) corev1.Container {
	env := []corev1.EnvVar{
		{Name: "ARTIFACT_KEYS", Value: joinComma(tr.Spec.Consumes)},
		{Name: "SDP_ARTIFACT_DIR", Value: workspaceMountPath},
		{Name: "SDP_HUB_BASE_URL", Value: b.HubBaseURL},
		// runner-auth.md §4：runId 进签发请求体、per-run token 进 bearer。
		{Name: "SDP_RUN_ID", Value: tr.Spec.HubRunID},
	}
	if tr.Spec.HubRunToken != "" {
		env = append(env, corev1.EnvVar{Name: "SDP_RUN_TOKEN", Value: tr.Spec.HubRunToken})
	}
	if b.HubAPIToken != "" {
		env = append(env, corev1.EnvVar{Name: "SDP_HUB_TOKEN", Value: b.HubAPIToken})
	}
	// Params can feed the download script too (e.g. ${KEY} already resolved
	// hub-side; plain $VERSION still works here).
	env = append(env, paramsToEnv(tr.Spec.Params)...)
	// The fetch script prefers $SDP_RUN_TOKEN, falling back to $SDP_HUB_TOKEN;
	// only the tokens available are injected.
	return corev1.Container{
		Name:    "fetch-artifacts",
		Image:   b.ArtifactImage,
		Command: []string{"sh", "-c", consumeFetchScript},
		Env:     env,
		VolumeMounts: []corev1.VolumeMount{
			{Name: "workspace", MountPath: workspaceMountPath},
		},
	}
}

// paramsToEnv converts run params into container env vars (G-5, runner half).
// Only shell-safe names are injected; reserved names are skipped so a param
// can never clobber PATH/HOME or inject loader settings. The hub-side ${KEY}
// substitution covers arbitrary names.
func paramsToEnv(params []sdpv1alpha1.Param) []corev1.EnvVar {
	var env []corev1.EnvVar
	for _, p := range params {
		if p.Name == "" || !envNameRe.MatchString(p.Name) || reservedEnv[p.Name] {
			continue
		}
		env = append(env, corev1.EnvVar{Name: p.Name, Value: p.Value})
	}
	return env
}

// mainContainer runs `sh {ScriptPath} {ScriptArgs...}` from the workspace,
// with the standard SDP_* env vars injected so build.sh/run.sh/test.sh can
// read pipeline context without the platform having to template them into
// the command line.
func (b *JobBuilder) mainContainer(tr *sdpv1alpha1.TaskRun) corev1.Container {
	command := tr.Spec.Command
	args := tr.Spec.Args
	if tr.Spec.ScriptPath != "" {
		command = []string{"sh", tr.Spec.ScriptPath}
		args = tr.Spec.ScriptArgs
	}

	env := append([]corev1.EnvVar{
		{Name: "SDP_PIPELINE_RUN", Value: tr.Spec.PipelineRunRef},
		{Name: "SDP_TASK_NAME", Value: tr.Spec.TaskName},
		{Name: "SDP_ARTIFACT_DIR", Value: workspaceMountPath},
		{Name: "SDP_HUB_BASE_URL", Value: b.HubBaseURL},
		// run 作用域制品上传（object-storage-switch.md §8）：任务脚本
		// `curl -T <file> "$SDP_HUB_BASE_URL/api/v1/runs/$SDP_RUN_ID/artifacts/<name>"`，
		// 归属（run→pipeline→component）由 hub 从 run 行解析，脚本不带租户上下文。
		{Name: "SDP_RUN_ID", Value: tr.Spec.HubRunID},
	})
	// runner-auth.md §3：per-run 机器 token（制品签发端点的机器身份），
	// 任务脚本上传走 upload-url 时以它作 bearer。空（hub 未装配）不注入。
	if tr.Spec.HubRunToken != "" {
		env = append(env, corev1.EnvVar{Name: "SDP_RUN_TOKEN", Value: tr.Spec.HubRunToken})
	}
	env = append(env, tr.Spec.Env...)
	// 鉴权开启时 hub API 需要 bearer；与 consume 容器同一 token 注入点，
	// auth 关闭时为空、脚本侧 [ -n ] 分支自然跳过。
	if b.HubAPIToken != "" {
		env = append(env, corev1.EnvVar{Name: "SDP_HUB_TOKEN", Value: b.HubAPIToken})
	}
	env = append(env, paramsToEnv(tr.Spec.Params)...)

	c := corev1.Container{
		Name:         "main",
		Image:        tr.Spec.Image,
		Command:      command,
		Args:         args,
		Env:          env,
		Resources:    tr.Spec.Resources,
		WorkingDir:   workspaceMountPath,
		VolumeMounts: []corev1.VolumeMount{{Name: "workspace", MountPath: workspaceMountPath}},
	}
	return c
}

// releaseContainer applies a software unit (Helm chart or raw manifest) into
// the target cluster. Values injected from the hub's parameter management are
// passed as `helm --set` pairs (chart) or an env var piped to `kubectl apply`
// (manifest). The release name defaults to the task name (sanitized); the
// runner never templates the chart itself — it only forwards the values.
// `${KEY}` placeholders were already expanded hub-side (G-5); run params are
// additionally injected as env for shell-level references.
func (b *JobBuilder) releaseContainer(tr *sdpv1alpha1.TaskRun) corev1.Container {
	spec := tr.Spec.ReleaseSpec
	if spec == nil {
		// Defensive: a Release task must carry a ReleaseSpec. Surface it as a
		// command that fails fast so the TaskRun records a clean Failed.
		return corev1.Container{
			Name:  "release",
			Image: b.HelmImage,
			Command: []string{"sh", "-c",
				"echo 'release task missing ReleaseSpec' >&2; exit 1"},
			WorkingDir:   workspaceMountPath,
			VolumeMounts: []corev1.VolumeMount{{Name: "workspace", MountPath: workspaceMountPath}},
		}
	}

	ns := spec.TargetNamespace
	if ns == "" {
		ns = tr.Spec.Namespace
	}
	releaseName := sanitizeReleaseName(tr.Spec.TaskName)

	switch spec.Source {
	case sdpv1alpha1.ReleaseSourceManifest:
		content := ""
		if spec.Manifest != nil {
			content = spec.Manifest.Content
		}
		env := []corev1.EnvVar{
			{Name: "SDP_MANIFEST", Value: content},
			{Name: "SDP_RELEASE_NS", Value: ns},
		}
		env = append(env, paramsToEnv(tr.Spec.Params)...)
		c := corev1.Container{
			Name:  "release",
			Image: firstNonEmpty(tr.Spec.Image, b.KubectlImage),
			Command: []string{"sh", "-c",
				`printf '%s' "$SDP_MANIFEST" | kubectl apply -f - --namespace "$SDP_RELEASE_NS"`},
			Env:          env,
			WorkingDir:   workspaceMountPath,
			VolumeMounts: []corev1.VolumeMount{{Name: "workspace", MountPath: workspaceMountPath}},
		}
		return c
	default: // ReleaseSourceChart (and unspecified → chart)
		chart := ""
		if spec.Chart != nil {
			chart = spec.Chart.Name
		}
		cmd := []string{"helm", "upgrade", "--install", releaseName, chart}
		if spec.Chart != nil {
			if spec.Chart.RepoURL != "" {
				cmd = append(cmd, "--repo", spec.Chart.RepoURL)
			}
			if spec.Chart.Version != "" {
				cmd = append(cmd, "--version", spec.Chart.Version)
			}
		}
		if ns != "" {
			cmd = append(cmd, "--namespace", ns)
		}
		// Values injected from the hub's parameter management.
		for k, v := range spec.Values {
			cmd = append(cmd, "--set", k+"="+v)
		}
		c := corev1.Container{
			Name:         "release",
			Image:        firstNonEmpty(tr.Spec.Image, b.HelmImage),
			Command:      cmd,
			WorkingDir:   workspaceMountPath,
			VolumeMounts: []corev1.VolumeMount{{Name: "workspace", MountPath: workspaceMountPath}},
		}
		return c
	}
}

// applyTaskDefaults funnels all O-31 hardening into one place (O-31 was
// previously scattered in per-container applyPrivileged calls):
//   - SecurityContext: privileged containers keep the bare privileged=true
//     context (G-4 dind/cind builds); non-privileged containers get the
//     default hardening (seccomp RuntimeDefault + no privilege escalation +
//     capabilities dropped) when HardenTaskContainers is on — the default —
//     and no SecurityContext at all when explicitly disabled.
//   - Resources: platform defaults fill only the slots the TaskRun spec left
//     unset; spec-provided requests/limits always win.
func (b *JobBuilder) applyTaskDefaults(c *corev1.Container, privileged bool) {
	if privileged {
		priv := true
		c.SecurityContext = &corev1.SecurityContext{Privileged: &priv}
	} else if b.HardenTaskContainers {
		c.SecurityContext = defaultSecurityContext(false)
	}
	if b.DefaultTaskResources != nil {
		c.Resources = mergeResourceDefaults(c.Resources, *b.DefaultTaskResources)
	}
}

// defaultSecurityContext returns the non-privileged baseline (O-31): seccomp
// RuntimeDefault, no privilege escalation, ALL capabilities dropped except
// NET_BIND_SERVICE (low-port binds are a legitimate task need; everything a
// dind/cind build requires is opt-in via Privileged). RunAsNonRoot is
// deliberately NOT forced: mainstream task images run as root and would fail
// outright — the honest mitigation is drop-ALL caps + no-new-privs, with
// Privileged reserved for build images that truly need it.
func defaultSecurityContext(privileged bool) *corev1.SecurityContext {
	if privileged {
		priv := true
		return &corev1.SecurityContext{Privileged: &priv}
	}
	noEsc := false
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: &noEsc,
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
			Add:  []corev1.Capability{"NET_BIND_SERVICE"},
		},
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// mergeResourceDefaults fills only unset slots: Requests/Limits maps absent
// from the spec are replaced by the platform defaults; maps present are kept
// verbatim (no per-key mixing — a spec that declares some requests is treated
// as "the task knows its footprint").
func mergeResourceDefaults(spec, defaults corev1.ResourceRequirements) corev1.ResourceRequirements {
	out := spec
	if out.Requests == nil && len(defaults.Requests) > 0 {
		out.Requests = defaults.Requests.DeepCopy()
	}
	if out.Limits == nil && len(defaults.Limits) > 0 {
		out.Limits = defaults.Limits.DeepCopy()
	}
	return out
}

// sanitizeReleaseName makes a task name safe to use as a Helm release name
// ([a-z0-9]([-a-z0-9]*[a-z0-9])?, <=53 chars).
func sanitizeReleaseName(name string) string {
	out := make([]rune, 0, len(name))
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			out = append(out, r)
		case r >= 'A' && r <= 'Z':
			out = append(out, r+('a'-'A'))
		case r == '-', r == '.':
			out = append(out, '-')
		default:
			out = append(out, '-')
		}
	}
	s := string(out)
	if s == "" {
		return "release"
	}
	if len(s) > 53 {
		s = s[:53]
	}
	// strip trailing non-alphanumeric
	for len(s) > 0 && (s[len(s)-1] == '-' || s[len(s)-1] == '.') {
		s = s[:len(s)-1]
	}
	return s
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func joinComma(ss []string) string {
	out := ""
	for i, s := range ss {
		if i > 0 {
			out += ","
		}
		out += s
	}
	return out
}
