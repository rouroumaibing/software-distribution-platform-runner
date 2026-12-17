// PipelineRunReconciler implements the DAG-scheduling half of the
// execution flow discussed earlier: each Reconcile call finds whichever
// DAG nodes have all their DependsOn satisfied and creates a TaskRun for
// each of them, then re-triggers itself (via the owned-TaskRun watch)
// once those complete, until the whole PipelineRun reaches a terminal
// phase. It never talks to the Job API directly — TaskRunReconciler owns
// that.
package controller

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/connector"
)

type PipelineRunReconciler struct {
	client.Client

	// Conn, when set, lets the reconciler stream status updates back to the
	// Hub. Left nil in unit tests / when the runner is started without a
	// Hub (e.g. a pure in-cluster CRD demo). Narrowed to HubConn so the
	// exec-mode callback transport (internal/execmode) satisfies the same
	// seam over HTTPS instead of the gateway WebSocket (RUNNER-INHUB §3.4).
	Conn HubConn

	// TargetName is this Runner's identity, copied into status reports so
	// the Hub can attribute the update (the Hub ultimately keys on the
	// connection's resolved target UUID, not this string).
	TargetName string

	// statusQueue holds outbound status frames in reconcile order. Per-
	// reconcile goroutines enqueued frames in goroutine-scheduling order,
	// letting a stale Running frame reach the hub after the terminal one;
	// one sender goroutine drains this queue FIFO (see statusSender).
	statusQueue chan *sdpv1alpha1.StatusUpdatePayload
	senderMu    sync.Mutex
}

// updateStatus persists the PipelineRun status and, if a Hub connection is
// wired, streams the same state up. Kept as one call so every reconcile path
// reports consistently instead of only the terminal ones.
func (r *PipelineRunReconciler) updateStatus(ctx context.Context, pr *sdpv1alpha1.PipelineRun) error {
	if err := r.Status().Update(ctx, pr); err != nil {
		return err
	}
	r.reportStatus(pr)
	return nil
}

// reportStatus best-effort streams the current PipelineRun phase + per-task
// summary to the Hub. The frame is pushed synchronously into a FIFO queue so
// the outbound order matches reconcile order (reconciles of one key are
// serialized), and the push never blocks the reconcile: a full queue evicts
// the oldest pending frame, keeping the freshest snapshot.
func (r *PipelineRunReconciler) reportStatus(pr *sdpv1alpha1.PipelineRun) {
	if r.Conn == nil {
		return
	}
	payload := &sdpv1alpha1.StatusUpdatePayload{
		TargetID:             r.TargetName,
		PipelineRunName:      pr.Name,
		PipelineRunNamespace: pr.Namespace,
		Phase:                pr.Status.Phase,
		Message:              pr.Status.Message,
		StartTime:            pr.Status.StartTime,
		CompletionTime:       pr.Status.CompletionTime,
		Tasks:                pr.Status.Tasks,
	}
	r.senderMu.Lock()
	if r.statusQueue == nil {
		r.statusQueue = make(chan *sdpv1alpha1.StatusUpdatePayload, statusQueueSize)
		go r.statusSender()
	}
	q := r.statusQueue
	r.senderMu.Unlock()
	select {
	case q <- payload:
	default:
		select {
		case <-q:
		default:
		}
		select {
		case q <- payload:
		default:
		}
	}
}

// statusSender drains the FIFO queue and delivers each frame to the hub,
// retrying frames the connector refused (full outbox) without changing their
// position, so ordering is preserved and a terminal frame is not dropped on
// a transient backpressure window. A frame whose retries are exhausted is
// logged and dropped; the hub-side terminal-state guard is the backstop.
func (r *PipelineRunReconciler) statusSender() {
	for payload := range r.statusQueue {
		var err error
		for attempt := 0; attempt < statusSendAttempts; attempt++ {
			if attempt > 0 {
				time.Sleep(statusSendBackoff << (attempt - 1))
			}
			err = r.Conn.Send(sdpv1alpha1.MessageStatusUpdate, payload)
			if err == nil || !errors.Is(err, connector.ErrOutboxFull) {
				break
			}
		}
		if err != nil {
			log.Printf("pipelinerun: status send failed for %s/%s after %d attempts: %v",
				payload.PipelineRunNamespace, payload.PipelineRunName, statusSendAttempts, err)
		}
	}
}

const (
	statusQueueSize    = 256
	statusSendAttempts = 5
	statusSendBackoff  = 200 * time.Millisecond
)

func (r *PipelineRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var pr sdpv1alpha1.PipelineRun
	if err := r.Get(ctx, req.NamespacedName, &pr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Operator commands (rerun, cancel) arrive as intents stamped by the
	// dispatch handlers; this reconciler consumes them and is the only writer
	// of PipelineRun status (see applyRerunReviveIntent / applyCancelIfRequested).
	if done, err := r.applyRerunReviveIntent(ctx, &pr); err != nil || done {
		return ctrl.Result{}, err
	}
	if done, err := r.applyCancelIfRequested(ctx, &pr); err != nil || done {
		return ctrl.Result{}, err
	}

	if pr.Status.Phase == "" {
		pr.Status.Phase = sdpv1alpha1.PipelineRunPending
	}
	if isTerminalPhase(pr.Status.Phase) {
		return ctrl.Result{}, nil // 终态,不用再处理
	}

	var taskRuns sdpv1alpha1.TaskRunList
	if err := r.List(ctx, &taskRuns, client.InNamespace(pr.Namespace), client.MatchingLabels{
		"sdp.io/pipeline-run": pr.Name,
	}); err != nil {
		return ctrl.Result{}, err
	}

	existingByName := map[string]*sdpv1alpha1.TaskRun{}
	for i := range taskRuns.Items {
		tr := &taskRuns.Items[i]
		existingByName[tr.Spec.TaskName] = tr
	}

	// 汇总状态到 PipelineRun.Status.Tasks,供 kubectl / Hub 一次性看到全貌。
	// Release 型任务同时回流 Rollout CR 的灰度快照(RUNNER-REFLUX-SPEC §3),
	// hub 据此落 rollout_runs,console 步宽调节自此有真实反馈环。
	var rollouts sdpv1alpha1.RolloutList
	if err := r.List(ctx, &rollouts, client.InNamespace(pr.Namespace), client.MatchingLabels{
		"sdp.io/pipeline-run": pr.Name,
	}); err != nil {
		return ctrl.Result{}, err
	}
	pr.Status.Tasks = summarizeTasks(pr.Spec.Tasks, existingByName, rolloutsByName(rollouts))

	// 有节点在等审批 -> 整个 PipelineRun 标记 WaitingApproval。
	if approval := findPendingApproval(pr.Spec.Tasks, existingByName); approval != nil {
		pr.Status.Phase = sdpv1alpha1.PipelineRunWaitingApproval
		pr.Status.CurrentApproval = approval
		return ctrl.Result{}, r.updateStatus(ctx, &pr)
	}
	pr.Status.CurrentApproval = nil

	// 有节点失败 -> 整个 PipelineRun 标记 Failed,停止调度新节点。尚未成为
	// runnable 的任务在 summary 层标 Skipped(与取消路径同语义:never
	// runnable = Skipped),否则 hub 的 DAG 记账里下游永远悬在 Pending。
	if hasFailedTask(existingByName) {
		pr.Status.Phase = sdpv1alpha1.PipelineRunFailed
		now := metav1.Now()
		pr.Status.Tasks = failedPropagationSummary(pr.Spec.Tasks, existingByName, &now)
		return ctrl.Result{}, r.updateStatus(ctx, &pr)
	}

	// 找出依赖已全部 Succeeded、但还没创建 TaskRun 的节点,批量创建。
	runnable := findRunnableTasks(pr.Spec.Tasks, existingByName)
	// G-1：运行命名空间内幂等 ensure 执行 SA + 最小部署 Role/RoleBinding，
	// 让 Release/Build Job 开箱即有部署权限（此前靠手工 SA shim）。
	if len(runnable) > 0 {
		if err := ensureRunRBAC(ctx, r.Client, pr.Spec.TargetNamespace, pr.Spec.ServiceAccountName); err != nil {
			return ctrl.Result{}, err
		}
	}
	for _, task := range runnable {
		tr := buildTaskRun(&pr, task)
		if err := controllerutil.SetControllerReference(&pr, tr, r.Scheme()); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, tr); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
	}

	if len(runnable) > 0 {
		pr.Status.Phase = sdpv1alpha1.PipelineRunRunning
	} else if allTasksSucceeded(pr.Spec.Tasks, existingByName) {
		pr.Status.Phase = sdpv1alpha1.PipelineRunSucceeded
		now := metav1.Now()
		pr.Status.CompletionTime = &now
	}

	return ctrl.Result{}, r.updateStatus(ctx, &pr)
}

// applyRerunReviveIntent consumes the rerun intent stamped by the dispatch
// handler. Failed and Succeeded runs are both revived to Running so the reset
// TaskRun gets rescheduled — the rerun handler deleted the target TaskRun
// (and downstream), and without a revive a rerun of a Succeeded run would be
// consumed silently. A Cancelled run stays cancelled. The handler never
// writes PipelineRun status — it only stamps this intent.
func (r *PipelineRunReconciler) applyRerunReviveIntent(ctx context.Context, pr *sdpv1alpha1.PipelineRun) (bool, error) {
	if pr.Annotations[sdpv1alpha1.AnnRerunRequested] != "true" {
		return false, nil
	}
	operator := pr.Annotations[sdpv1alpha1.AnnRerunOperator]
	base := pr.DeepCopy()
	delete(pr.Annotations, sdpv1alpha1.AnnRerunRequested)
	delete(pr.Annotations, sdpv1alpha1.AnnRerunOperator)
	if err := r.Patch(ctx, pr, client.MergeFrom(base)); err != nil {
		return true, err
	}
	if pr.Status.Phase != sdpv1alpha1.PipelineRunFailed && pr.Status.Phase != sdpv1alpha1.PipelineRunSucceeded {
		return true, nil
	}
	pr.Status.Phase = sdpv1alpha1.PipelineRunRunning
	pr.Status.CompletionTime = nil
	pr.Status.Message = "rerun requested"
	if operator != "" {
		pr.Status.Message = "rerun requested by " + operator
	}
	return true, r.updateStatus(ctx, pr)
}

// --- DAG 推进的核心逻辑,全部是纯函数,方便单测,不直接碰 K8s API ---

func findRunnableTasks(tasks []sdpv1alpha1.PipelineTaskSpec, existing map[string]*sdpv1alpha1.TaskRun) []sdpv1alpha1.PipelineTaskSpec {
	var runnable []sdpv1alpha1.PipelineTaskSpec
	for _, t := range tasks {
		if _, started := existing[t.Name]; started {
			continue
		}
		if !dependenciesSatisfied(t.DependsOn, existing) {
			continue
		}
		// Within a Serial stage, a task may only start once every earlier
		// task in the same stage has Succeeded — enforcing one-at-a-time
		// ordering without the hub having to synthesize DependsOn (C-06).
		if serialBlocked(t, tasks, existing) {
			continue
		}
		runnable = append(runnable, t)
	}
	return runnable
}

// serialBlocked reports whether t must wait because it lives in a Serial
// stage and an earlier sibling in that stage hasn't Succeeded yet. Parallel
// (or unstaged) tasks are never blocked this way.
func serialBlocked(t sdpv1alpha1.PipelineTaskSpec, tasks []sdpv1alpha1.PipelineTaskSpec, existing map[string]*sdpv1alpha1.TaskRun) bool {
	if t.Stage == "" || t.ExecutionMode != sdpv1alpha1.ExecutionModeSerial {
		return false
	}
	for _, other := range tasks {
		if other.Stage != t.Stage || other.ExecutionMode != sdpv1alpha1.ExecutionModeSerial {
			continue
		}
		// "earlier" = appears before t in Spec.Tasks (declaration order is
		// the serial order).
		if orderIndex(tasks, other.Name) >= orderIndex(tasks, t.Name) {
			continue
		}
		tr, ok := existing[other.Name]
		if !ok || tr.Status.Phase != sdpv1alpha1.TaskRunSucceeded {
			return true
		}
	}
	return false
}

func orderIndex(tasks []sdpv1alpha1.PipelineTaskSpec, name string) int {
	for i, t := range tasks {
		if t.Name == name {
			return i
		}
	}
	return -1
}

func dependenciesSatisfied(dependsOn []string, existing map[string]*sdpv1alpha1.TaskRun) bool {
	for _, dep := range dependsOn {
		tr, ok := existing[dep]
		if !ok || tr.Status.Phase != sdpv1alpha1.TaskRunSucceeded {
			return false
		}
	}
	return true
}

func allTasksSucceeded(tasks []sdpv1alpha1.PipelineTaskSpec, existing map[string]*sdpv1alpha1.TaskRun) bool {
	for _, t := range tasks {
		tr, ok := existing[t.Name]
		if !ok || tr.Status.Phase != sdpv1alpha1.TaskRunSucceeded {
			return false
		}
	}
	return true
}

func hasFailedTask(existing map[string]*sdpv1alpha1.TaskRun) bool {
	for _, tr := range existing {
		if tr.Status.Phase == sdpv1alpha1.TaskRunFailed {
			return true
		}
	}
	return false
}

func findPendingApproval(tasks []sdpv1alpha1.PipelineTaskSpec, existing map[string]*sdpv1alpha1.TaskRun) *sdpv1alpha1.ApprovalStatus {
	for _, t := range tasks {
		if t.Type != sdpv1alpha1.TaskTypeApproval {
			continue
		}
		tr, ok := existing[t.Name]
		if !ok || tr.Status.Phase != sdpv1alpha1.TaskRunPending {
			continue
		}
		if tr.Status.Approval != nil {
			return tr.Status.Approval
		}
	}
	return nil
}

// failedPropagationSummary rebuilds the run's task summary when the run
// fails: tasks that never became runnable are marked Skipped (same
// semantics as the cancel path — "never runnable" is what Skipped means),
// so the hub's DAG ledger shows the propagation boundary instead of a
// dangling Pending. Tasks that already have a TaskRun keep their live
// phase — their Job may still finish and report a real terminal phase.
func failedPropagationSummary(tasks []sdpv1alpha1.PipelineTaskSpec, existing map[string]*sdpv1alpha1.TaskRun, now *metav1.Time) []sdpv1alpha1.TaskRunStatusSummary {
	summaries := summarizeTasks(tasks, existing, nil)
	for i := range summaries {
		s := &summaries[i]
		if isTerminalTaskPhase(s.Phase) {
			continue
		}
		s.Message = "upstream task failed"
		if s.TaskRunRef == "" {
			s.Phase = sdpv1alpha1.TaskRunSkipped
		}
	}
	return summaries
}

func summarizeTasks(tasks []sdpv1alpha1.PipelineTaskSpec, existing map[string]*sdpv1alpha1.TaskRun, rollouts map[string]*sdpv1alpha1.Rollout) []sdpv1alpha1.TaskRunStatusSummary {
	summaries := make([]sdpv1alpha1.TaskRunStatusSummary, 0, len(tasks))
	for _, t := range tasks {
		tr, ok := existing[t.Name]
		if !ok {
			summaries = append(summaries, sdpv1alpha1.TaskRunStatusSummary{Name: t.Name, Phase: sdpv1alpha1.TaskRunPending})
			continue
		}
		summaries = append(summaries, sdpv1alpha1.TaskRunStatusSummary{
			Name:           t.Name,
			TaskRunRef:     tr.Name,
			UID:            string(tr.UID),
			Phase:          tr.Status.Phase,
			RetryCount:     tr.Status.RetryCount,
			StartTime:      tr.Status.StartTime,
			CompletionTime: tr.Status.CompletionTime,
			Message:        tr.Status.Message,
			Rollout:        rolloutSummaryFor(tr, rollouts),
		})
	}
	return summaries
}

// rolloutsByName indexes a PipelineRun's Rollout CRs by their owning TaskRun
// name (label sdp.io/task-run, set at creation in reconcileRollout).
func rolloutsByName(list sdpv1alpha1.RolloutList) map[string]*sdpv1alpha1.Rollout {
	out := make(map[string]*sdpv1alpha1.Rollout, len(list.Items))
	for i := range list.Items {
		ro := &list.Items[i]
		out[ro.Labels["sdp.io/task-run"]] = ro
	}
	return out
}

// rolloutSummaryFor projects the owning Rollout CR's status into the reflux
// snapshot (RUNNER-REFLUX-SPEC §3). nil for non-Release tasks or when the CR
// hasn't been created yet — the omitempty keeps those frames unchanged.
func rolloutSummaryFor(tr *sdpv1alpha1.TaskRun, rollouts map[string]*sdpv1alpha1.Rollout) *sdpv1alpha1.RolloutStatusSummary {
	if tr.Status.RolloutRef == "" {
		return nil
	}
	ro, ok := rollouts[tr.Name]
	if !ok {
		return nil
	}
	return &sdpv1alpha1.RolloutStatusSummary{
		Phase:            ro.Status.Phase,
		CurrentStepIndex: int(ro.Status.CurrentStepIndex),
		CurrentWeight:    int(ro.Status.CurrentWeight),
		WorkloadRef:      ro.Spec.WorkloadRef,
		Message:          ro.Status.Message,
	}
}

func buildTaskRun(pr *sdpv1alpha1.PipelineRun, task sdpv1alpha1.PipelineTaskSpec) *sdpv1alpha1.TaskRun {
	var repo *sdpv1alpha1.RepoSource
	if task.Repo != nil {
		repo = task.Repo
	} else {
		repo = pr.Spec.Repo
	}

	return &sdpv1alpha1.TaskRun{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pr.Name + "-" + task.Name,
			Namespace: pr.Namespace,
			Labels: map[string]string{
				"sdp.io/pipeline-run": pr.Name,
				"sdp.io/task":         task.Name,
			},
		},
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef:     pr.Name,
			TaskName:           task.Name,
			Type:               task.Type,
			Image:              task.Image,
			ScriptPath:         task.ScriptPath,
			ScriptArgs:         task.ScriptArgs,
			Command:            task.Command,
			Args:               task.Args,
			Repo:               repo,
			Produces:           task.Produces,
			Consumes:           task.Consumes,
			Namespace:          pr.Spec.TargetNamespace,
			ServiceAccountName: pr.Spec.ServiceAccountName,
			TimeoutSeconds:     task.TimeoutSeconds,
			ApprovalConfig:     task.ApprovalConfig,
			RolloutSpec:        task.RolloutSpec,
			// G-9 修复（2026-09-26 E2E）：此前漏拷 ReleaseSpec —— 普通（非
			// canary）Release 任务的 TaskRun 无 ReleaseSpec，Job 必然以
			// "release task missing ReleaseSpec" 失败，Release 类型整体不可用。
			ReleaseSpec: task.ReleaseSpec,
			// G-5（runner 半边）：run 级参数注入 TaskRun，Job 构建时转成
			// 容器 env；G-4：特权模式透传（dind/cind 构建镜像）。
			Params:     pr.Spec.Params,
			Privileged: task.Privileged,
			// hub 侧 run 行 ID → Job env SDP_RUN_ID（run 作用域制品上传）。
			HubRunID: pr.Spec.HubRunID,
			// runner-auth.md §3：per-run token 同路透传 → Job env
			// SDP_RUN_TOKEN（制品签发端点的机器身份）。
			HubRunToken: pr.Spec.HubRunToken,
		},
	}
}

func (r *PipelineRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&sdpv1alpha1.PipelineRun{}).
		Owns(&sdpv1alpha1.TaskRun{}). // TaskRun 状态变化会触发父 PipelineRun 重新 Reconcile
		// D-01 修复（2026-09-23 第十八批）：manager 启动失败重试会在**同一进程**
		// 里重建 manager——controller-runtime 默认按 controller 名去重（指标唯一），
		// 二次 Setup 会报 "controller with name pipelinerun already exists"，
		// 把一次瞬时 cache-sync 超时放大成永久 CrashLoop。SkipNameValidation
		// 关掉该校验，重试语义才成立（旧 manager 已停，不会双跑）。
		WithOptions(controller.Options{SkipNameValidation: &skipNameValidation}).
		Complete(r)
}

// skipNameValidation is shared by all reconcilers in this binary; a value
// (non-nil pointer) must be passed or controller-runtime rejects the option.
var skipNameValidation = true

// statusSender is the minimal surface ResyncAll needs to push a status frame
// back to the Hub. connector.Client satisfies it; a test double can capture
// payloads without a live WebSocket.
type statusSender interface {
	Send(t sdpv1alpha1.MessageType, payload any) error
}

// HubConn is the hub-facing send seam every reconciler reports through.
// Two implementations exist: connector.Client (gateway WebSocket track) and
// the exec-mode callback client (internal/execmode, HTTPS reflux — the
// in-hub executor's Job containers report through it; RUNNER-INHUB §3.4/§5).
type HubConn interface {
	Send(t sdpv1alpha1.MessageType, payload any) error
}

// ResyncAll re-asserts this Runner's local state with the Hub after a
// (re)connection: it lists every non-terminal PipelineRun owned by this
// target and re-sends its current status. The Hub already runs DrainTarget
// on connect; this is the Runner counterpart so in-flight work isn't
// silently lost across a connection blip (C-05). Best-effort: a single
// failed send doesn't abort the rest.
func ResyncAll(ctx context.Context, c client.Client, sender statusSender, targetName string) error {
	var list sdpv1alpha1.PipelineRunList
	if err := c.List(ctx, &list, client.MatchingLabels{"sdp.io/target": targetName}); err != nil {
		return err
	}
	for i := range list.Items {
		pr := &list.Items[i]
		if isTerminalPhase(pr.Status.Phase) {
			continue
		}
		payload := &sdpv1alpha1.StatusUpdatePayload{
			TargetID:             targetName,
			PipelineRunName:      pr.Name,
			PipelineRunNamespace: pr.Namespace,
			Phase:                pr.Status.Phase,
			Message:              pr.Status.Message,
			StartTime:            pr.Status.StartTime,
			CompletionTime:       pr.Status.CompletionTime,
			Tasks:                pr.Status.Tasks,
		}
		if err := sender.Send(sdpv1alpha1.MessageStatusUpdate, payload); err != nil {
			log.Printf("pipelinerun: resync send failed for %s/%s: %v", pr.Namespace, pr.Name, err)
		}
	}
	return nil
}

func isTerminalPhase(phase sdpv1alpha1.PipelineRunPhase) bool {
	switch phase {
	case sdpv1alpha1.PipelineRunSucceeded,
		sdpv1alpha1.PipelineRunFailed,
		sdpv1alpha1.PipelineRunCancelled:
		return true
	default:
		return false
	}
}
