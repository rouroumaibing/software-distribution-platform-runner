// Package agentops executes hub-dispatched agent operations (§9.5 exec,
// UNIMPLEMENTED-MODULES-PLAN §16.5). The Runner is the direct-connect
// executor: it receives an AgentOpDispatchPayload via HTTP claim from the
// hub's shared ledger (WS carries only a lightweight notify) and runs the
// command as a Kubernetes Job — in its own cluster (agent access, in-cluster
// credentials) or in the target cluster described by the payload's kubeconfig
// (kubeconfig access).
//
// Why a Job for exec (steelman §16.5): a Job is K8s-native audit trail (the
// pod spec records exactly what ran), gives timeout/backoff semantics for
// free (batchv1), and matches the TaskRun execution model this Runner already
// uses. An in-process pod-exec was rejected: it has no "which pod" answer for
// a cluster-scoped exec request and leaves no object behind. The self-upgrade
// op is the deliberate exception (INSTALL-UPGRADE-EXECUTOR-DESIGN §4.1): the
// runner patches its own Deployment via client-go instead of a Job — a Job
// would be a redundant execution layer whose idempotency/audit semantics the
// hub ledger and K8s events already cover.
//
// Output streaming: pod logs are polled (not tailed) and shipped as
// agent_op_log chunks; the hub persists them (agent_op_logs) so late SSE
// subscribers replay the full output. Poll-with-offset keeps the
// implementation simple and restart-safe; ops output is bounded by the
// overall timeout.
package agentops

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	runnerapi "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// Default execution knobs; overridable via env in cmd/runner/main.go.
const (
	// STATUS #22① / G-7 彻底化：exec 镜像统一为 runner 自身镜像（ubuntu 基座
	// 内置 shell + vendored kubectl/helm/git/curl，与 runner pod 同镜像同节点
	// → IfNotPresent 零拉取）。chart 注入 SDP_AGENT_EXEC_IMAGE = image.imageAddr
	// （单一真源，外部 registry 形态自动跟随）；本常量仅为 chart 恒注入后的
	// 兜底，不再指向第三方工具镜像。
	DefaultImage   = "harbor.sdpworkflow.com/sdp/software-distribution-platform-runner:latest"
	DefaultTimeout = 10 * time.Minute

	// 自升级（INSTALL-UPGRADE-EXECUTOR-DESIGN §4.1）：client-go patch 形态，
	// 升级路径零镜像依赖、零独立执行体。runner 自身镜像前缀（新镜像 = 前缀
	// + ":" + op.Detail 的版本）。
	DefaultRunnerImageName = "harbor.sdpworkflow.com/sdp/software-distribution-platform-runner"
	DefaultSelfDeployment  = "runner"
	DefaultSelfContainer   = "container-1"

	// jobTTLSeconds removes the finished Job from the target cluster one
	// hour after completion. The durable audit trail lives hub-side
	// (agent_ops + agent_op_logs), so the cluster copy is transient.
	jobTTLSeconds = int32(3600)

	// fallbackNamespace receives the op Job when the payload carries no
	// environment namespace (exec against a target without an env binding).
	fallbackNamespace = "default"
)

// Sender is the subset of connector.Client the handler needs: report status
// and log chunks back to the hub.
type Sender interface {
	Send(t runnerapi.MessageType, payload any) error
}

// Handler processes MessageAgentOp frames. Handle returns immediately (the
// op runs on its own goroutine) so a long exec never blocks the connector's
// read loop — the same non-blocking contract every dispatch handler keeps.
type Handler struct {
	// Clientset is the in-cluster client (agent-access ops). Per-op
	// kubeconfig clients are built on demand for kubeconfig-access ops.
	Clientset  *kubernetes.Clientset
	TargetName string
	Conn       Sender
	Image      string
	Timeout    time.Duration

	// Self-upgrade knobs (INSTALL-UPGRADE-EXECUTOR-DESIGN §4.1), wired from
	// env in cmd/runner/main.go. SelfNamespace empty = read the in-cluster
	// namespace file at execution time.
	SelfNamespace   string
	SelfDeployment  string
	SelfContainer   string
	SelfRunnerImage string // 镜像名（不含 tag），新镜像 = SelfRunnerImage + ":" + 版本

	// SelfUpgradeDisabled：部署方显式关闭自升级（chart runner.selfUpgrade.enabled=false
	// 注入 SDP_UPGRADE_DISABLED=true）。关闭后收到 upgrade op 一律回 failed ——
	// 静默忽略会让 hub 把 op 永远挂在 running、靠 15min 超时对账才收口；
	// 显式 failed 让发起方立即知道该 target 不支持自我替换。
	SelfUpgradeDisabled bool

	// Graceful shutdown (runner/features/graceful-shutdown.md): in-flight op
	// tracking + the shutdown flag. Handle rejects new ops once shutting
	// down; Shutdown waits (bounded) for the in-flight ops to finish their
	// terminal reports before the process exits.
	shuttingDown atomic.Bool
	inFlight     sync.WaitGroup
}

// Handle decodes and launches. Decode errors are returned (the connector
// logs them); execution errors are reported to the hub as op status. Once
// Shutdown has been requested, new ops are rejected with an explicit failed
// report — silently dropping them would leave the hub ledger hanging until a
// sweep picks it up.
func (h *Handler) Handle(payload json.RawMessage) error {
	var p runnerapi.AgentOpDispatchPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("agentops: decode dispatch payload: %w", err)
	}
	// Count first, then check the shutdown flag: checking first would race a
	// concurrent Shutdown (flag set between the check and the count) and
	// leave one in-flight op unaccounted for in the wait. An op rejected by
	// the flag releases its count immediately.
	h.inFlight.Add(1)
	if h.shuttingDown.Load() {
		h.inFlight.Done()
		h.reportDirect(p.OpID, runnerapi.AgentOpStatusFailed, "runner is shutting down")
		return nil
	}
	go func() {
		defer h.inFlight.Done()
		h.execute(p)
	}()
	return nil
}

// reportDirect sends one terminal status outside the per-op goroutine
// (shutdown-rejection path).
func (h *Handler) reportDirect(opID, status, message string) {
	if err := h.Conn.Send(runnerapi.MessageAgentOpStatus, runnerapi.AgentOpStatusPayload{
		OpID: opID, Status: status, Message: message,
	}); err != nil {
		log.Printf("agentops: report %s for op %s failed: %v", status, opID, err)
	}
}

// Shutdown flips the shutdown flag (new ops rejected from here on) and waits
// up to graceWindow for the in-flight ops to finish their terminal reports.
// The window is bounded on purpose: exec ops may run up to the overall op
// timeout (10min by default) while the pod's terminationGracePeriod is 30s —
// ops that outlive the window are abandoned here and their terminal states
// are owned by the hub-side sweeps (queued/dispatched/running reconcilers),
// so nothing hangs permanently either way.
func (h *Handler) Shutdown(graceWindow time.Duration) {
	h.shuttingDown.Store(true)
	done := make(chan struct{})
	go func() {
		h.inFlight.Wait()
		close(done)
	}()
	select {
	case <-done:
		log.Printf("agentops: all in-flight ops finished, clean shutdown")
	case <-time.After(graceWindow):
		log.Printf("agentops: shutdown grace window %s elapsed with ops still running; hub-side reconciliation owns their terminal states", graceWindow)
	}
}

// BuildJobSpec is the pure part of execution: it turns a dispatch payload
// into the batchv1.Job plus the namespace it runs in. Kept side-effect-free
// so the op envelope is unit-testable without a cluster.
func BuildJobSpec(p *runnerapi.AgentOpDispatchPayload, image string) (string, *batchv1.Job) {
	ns := p.Namespace
	if ns == "" {
		ns = fallbackNamespace
	}
	backoffLimit := int32(0)
	ttl := jobTTLSeconds
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			// GenerateName lets the apiserver dedupe concurrent creates of
			// the same op (e.g. a drained offline queue racing a redelivery).
			GenerateName: "sdp-agentop-",
			Namespace:    ns,
			Labels: map[string]string{
				"sdp.io/agent-op": p.OpID,
				"sdp.io/target":   p.TargetID,
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:    "exec",
						Image:   image,
						Command: []string{"sh", "-c", p.Detail},
					}},
				},
			},
		},
	}
	return ns, job
}

func (h *Handler) execute(p runnerapi.AgentOpDispatchPayload) {
	ctx, cancel := context.WithTimeout(context.Background(), h.timeout())
	defer cancel()

	report := func(status, message string) {
		if err := h.Conn.Send(runnerapi.MessageAgentOpStatus, runnerapi.AgentOpStatusPayload{
			OpID: p.OpID, Status: status, Message: message,
		}); err != nil {
			log.Printf("agentops: report %s for op %s failed: %v", status, p.OpID, err)
		}
	}
	sendChunk := func(stream, chunk string) {
		if chunk == "" {
			return
		}
		if err := h.Conn.Send(runnerapi.MessageAgentOpLog, runnerapi.AgentOpLogPayload{
			OpID: p.OpID, Stream: stream, Chunk: chunk,
		}); err != nil {
			log.Printf("agentops: log chunk for op %s failed: %v", p.OpID, err)
		}
	}

	if err := h.Conn.Send(runnerapi.MessageAgentOpStatus, runnerapi.AgentOpStatusPayload{
		OpID: p.OpID, Status: runnerapi.AgentOpStatusRunning,
	}); err != nil {
		log.Printf("agentops: report running for op %s failed: %v", p.OpID, err)
	}

	if p.OpType == runnerapi.AgentOpTypeUpgrade {
		h.executeUpgrade(p, report, sendChunk)
		return
	}
	if p.OpType != runnerapi.AgentOpTypeExec {
		report(runnerapi.AgentOpStatusFailed, fmt.Sprintf("runner cannot execute op type %q", p.OpType))
		return
	}

	cs := h.Clientset
	if len(p.Kubeconfig) > 0 {
		cfg, err := clientcmd.RESTConfigFromKubeConfig(p.Kubeconfig)
		if err != nil {
			report(runnerapi.AgentOpStatusFailed, fmt.Sprintf("invalid kubeconfig: %v", err))
			return
		}
		cs, err = kubernetes.NewForConfig(cfg)
		if err != nil {
			report(runnerapi.AgentOpStatusFailed, fmt.Sprintf("build client from kubeconfig: %v", err))
			return
		}
	}
	if cs == nil {
		report(runnerapi.AgentOpStatusFailed, "no cluster credentials available (no in-cluster config, no kubeconfig)")
		return
	}

	ns, job := BuildJobSpec(&p, h.image())
	created, err := cs.BatchV1().Jobs(ns).Create(ctx, job, metav1.CreateOptions{})
	if kerrors.IsNotFound(err) {
		// Namespace missing on a fresh target: create it (best effort — the
		// runner's SA may lack the permission, then the op fails visibly).
		if _, nsErr := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: ns},
		}, metav1.CreateOptions{}); nsErr != nil && !kerrors.IsAlreadyExists(nsErr) {
			log.Printf("agentops: create namespace %s for op %s: %v", ns, p.OpID, nsErr)
		}
		created, err = cs.BatchV1().Jobs(ns).Create(ctx, job, metav1.CreateOptions{})
	}
	if err != nil {
		report(runnerapi.AgentOpStatusFailed, fmt.Sprintf("create job: %v", err))
		return
	}
	log.Printf("agentops: op %s executing as job %s/%s", p.OpID, ns, created.Name)

	status, message := h.watchJob(ctx, cs, ns, created.Name, sendChunk)
	report(status, message)
}

// watchJob polls the Job until completion (or ctx timeout), shipping new log
// bytes every tick. Returns the terminal op status + message.
func (h *Handler) watchJob(ctx context.Context, cs *kubernetes.Clientset, ns, jobName string, sendChunk func(stream, chunk string)) (string, string) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	offsets := map[string]int64{}

	for {
		select {
		case <-ctx.Done():
			return runnerapi.AgentOpStatusFailed, fmt.Sprintf("execution timed out after %s", h.timeout())
		case <-ticker.C:
		}

		job, err := cs.BatchV1().Jobs(ns).Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			return runnerapi.AgentOpStatusFailed, fmt.Sprintf("get job: %v", err)
		}
		pods := drainLogs(ctx, cs, ns, jobName, offsets, sendChunk)

		if job.Status.Succeeded > 0 {
			return runnerapi.AgentOpStatusSucceeded, ""
		}
		for _, c := range job.Status.Conditions {
			if c.Type == batchv1.JobFailed {
				return runnerapi.AgentOpStatusFailed, c.Message
			}
		}
		// Pull 失败快速显影（A2 v2）：拉不到镜像的 pod 停在 ImagePullBackOff，
		// backoffLimit=0 的 Job 永远到不了 JobFailed condition，只能靠整体
		// 超时兜底——等待循环直接把它转成带镜像名的精确 failed。
		if img, reason := pullFailure(pods); img != "" {
			return runnerapi.AgentOpStatusFailed, fmt.Sprintf("image pull failed: %s (%s)", img, reason)
		}
	}
}

// pullStuckReasons are the pod waiting reasons that mean "container never
// started because its image/config could not be resolved". CrashLoopBackOff
// is deliberately absent: a crashing container pulled its image fine and the
// JobFailed condition owns that failure class.
var pullStuckReasons = map[string]bool{
	"ErrImagePull":               true,
	"ImagePullBackOff":           true,
	"CreateContainerConfigError": true,
}

// pullFailure reports the first pre-running container failure across the
// Job's pods as (image, reason); empty strings when no pod is stuck. Pure
// function so the envelope is unit-testable without a cluster (same pattern
// as BuildJobSpec).
func pullFailure(pods []corev1.Pod) (string, string) {
	for i := range pods {
		pod := &pods[i]
		for j := range pod.Status.InitContainerStatuses {
			if img, ok := stuckPullImage(pod, true, pod.Status.InitContainerStatuses[j]); ok {
				return img, pod.Status.InitContainerStatuses[j].State.Waiting.Reason
			}
		}
		for j := range pod.Status.ContainerStatuses {
			if img, ok := stuckPullImage(pod, false, pod.Status.ContainerStatuses[j]); ok {
				return img, pod.Status.ContainerStatuses[j].State.Waiting.Reason
			}
		}
	}
	return "", ""
}

// stuckPullImage checks one container status against pullStuckReasons and
// resolves the failing container's image from the pod spec (status only
// carries the container name).
func stuckPullImage(pod *corev1.Pod, init bool, cs corev1.ContainerStatus) (string, bool) {
	w := cs.State.Waiting
	if w == nil || !pullStuckReasons[w.Reason] {
		return "", false
	}
	containers := pod.Spec.Containers
	if init {
		containers = pod.Spec.InitContainers
	}
	for i := range containers {
		if containers[i].Name == cs.Name {
			return containers[i].Image, true
		}
	}
	return cs.Name, true // spec missing (deleted mid-poll): report the container name
}

// drainLogs ships each pod's log bytes past the per-pod offset. Pods are
// visited in name order so chunk order is stable across ticks. The full log
// is re-read each tick and only the delta is sent — exec output is bounded by
// the overall timeout, so re-read cost is proportionate and the code stays
// restart-safe without persistent per-pod readers. Returns the pod list so
// the caller can reuse it for pull-failure detection without a second List.
func drainLogs(ctx context.Context, cs *kubernetes.Clientset, ns, jobName string, offsets map[string]int64, sendChunk func(stream, chunk string)) []corev1.Pod {
	pods, err := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil {
		return nil // transient; retried next tick
	}
	names := make([]string, 0, len(pods.Items))
	for _, pod := range pods.Items {
		names = append(names, pod.Name)
	}
	sort.Strings(names)

	for _, name := range names {
		req := cs.CoreV1().Pods(ns).GetLogs(name, &corev1.PodLogOptions{})
		stream, err := req.Stream(ctx)
		if err != nil {
			continue // pod not ready yet
		}
		buf, _ := io.ReadAll(stream)
		stream.Close()
		sent := offsets[name]
		if int64(len(buf)) > sent {
			sendChunk(runnerapi.AgentOpStreamStdout, string(buf[sent:]))
			offsets[name] = int64(len(buf))
		}
	}
	return pods.Items
}

func (h *Handler) image() string {
	if h.Image != "" {
		return h.Image
	}
	return DefaultImage
}

// executeUpgrade runs the self-upgrade op (INSTALL-UPGRADE-EXECUTOR-DESIGN
// §4.1): a client-go strategic-merge patch flips the runner Deployment's
// image to the target version. No upgrade Job — the runner IS the executor
// here; a Job would be a redundant layer whose idempotency/audit semantics
// the hub ledger and K8s events already cover, and its kubectl image would
// reintroduce a third-party tool image (G-7 彻底化裁定：零第三方工具镜像).
// Patch failure → synchronous failed report (the pod has not been replaced,
// so the report always lands). Patch success → silence: with multiple
// replicas and maxUnavailable > 0 the patching pod may be killed in the
// first rollout batch, so no wait-and-observe window can be guaranteed — the
// hub reconciles the terminal state from the new runner's agent_info frame
// (RUNNER-REFLUX-SPEC §5) and the 15-min upgrade sweep judges if it never
// comes back. Idempotency is natural: re-patching the same image is a no-op.
func (h *Handler) executeUpgrade(p runnerapi.AgentOpDispatchPayload, report func(status, message string), sendChunk func(stream, chunk string)) {
	if h.SelfUpgradeDisabled {
		report(runnerapi.AgentOpStatusFailed, "self-upgrade disabled on this runner (chart runner.selfUpgrade.enabled=false)")
		return
	}
	if p.Detail == "" {
		report(runnerapi.AgentOpStatusFailed, "upgrade op carries no target version")
		return
	}
	cs := h.Clientset
	if cs == nil {
		report(runnerapi.AgentOpStatusFailed, "no in-cluster credentials for self-upgrade")
		return
	}
	ns := h.selfNamespace()
	opts := h.upgradeOpts(ns)
	patch, err := BuildUpgradePatch(&p, opts)
	if err != nil {
		report(runnerapi.AgentOpStatusFailed, fmt.Sprintf("build upgrade patch: %v", err))
		return
	}
	ctx := context.Background()
	if _, err := cs.AppsV1().Deployments(ns).Patch(ctx, opts.Deployment, types.StrategicMergePatchType, patch, metav1.PatchOptions{}); err != nil {
		report(runnerapi.AgentOpStatusFailed, fmt.Sprintf("patch deployment %s/%s: %v", ns, opts.Deployment, err))
		return
	}
	newImage := opts.NewImage + ":" + p.Detail
	log.Printf("agentops: upgrade op %s patched deployment %s/%s image to %s; hub reconciliation owns the terminal state", p.OpID, ns, opts.Deployment, newImage)
	sendChunk(runnerapi.AgentOpStreamStdout, fmt.Sprintf("deployment %s/%s image patched to %s\n", ns, opts.Deployment, newImage))
}

// upgradeOpts resolves the self-upgrade patch knobs (env > defaults), kept as
// a small struct so BuildUpgradePatch stays pure and unit-testable.
type upgradeOpts struct {
	Namespace  string
	Deployment string
	Container  string
	NewImage   string
}

func (h *Handler) upgradeOpts(ns string) upgradeOpts {
	return upgradeOpts{
		Namespace:  ns,
		Deployment: orDefault(h.SelfDeployment, DefaultSelfDeployment),
		Container:  orDefault(h.SelfContainer, DefaultSelfContainer),
		NewImage:   orDefault(h.SelfRunnerImage, DefaultRunnerImageName),
	}
}

func orDefault(v, def string) string {
	if v != "" {
		return v
	}
	return def
}

// BuildUpgradePatch is the pure part of the self-upgrade op: the strategic
// merge patch body that sets the runner container's image to name:version.
// Pure function (no I/O) so the envelope is unit-testable (same pattern as
// BuildJobSpec).
func BuildUpgradePatch(p *runnerapi.AgentOpDispatchPayload, o upgradeOpts) ([]byte, error) {
	image := o.NewImage + ":" + p.Detail
	return json.Marshal(map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []map[string]any{
						{"name": o.Container, "image": image},
					},
				},
			},
		},
	})
}

// selfNamespace resolves the runner's own namespace: explicit override wins,
// otherwise the in-cluster service-account namespace file.
func (h *Handler) selfNamespace() string {
	if h.SelfNamespace != "" {
		return h.SelfNamespace
	}
	if b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
		return strings.TrimSpace(string(b))
	}
	return fallbackNamespace
}

func (h *Handler) timeout() time.Duration {
	if h.Timeout > 0 {
		return h.Timeout
	}
	return DefaultTimeout
}
