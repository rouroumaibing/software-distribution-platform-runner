package execmode

// Kubernetes exec path (PLANS #41 / HUB-CONTROL-PLANE §3.6): the single-use
// base-cluster Job connects to the TARGET cluster with the mounted kubeconfig
// and submits one short-lived task Job per task. No CRD/CR/controller is
// installed or watched in the target cluster — the hub table is the only
// state machine and every task Job disappears when it finishes.

import (
	"context"
	"embed"
	"fmt"
	"log"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/executor"
)

//go:embed crds/*.yaml
var crdFS embed.FS

const (
	pollInterval = 2 * time.Second
	segmentNS    = "sdp-run"
)

// runKubernetes executes the segment directly against the target API server.
// paused=true means the segment reached an approval gate and must not report a
// terminal run phase — the hub will enqueue the resume segment after a human
// decision.
func runKubernetes(ctx context.Context, m *connMaterial, cb *CallbackClient) (bool, error) {
	p := m.Payload
	if len(m.Kubeconfig) == 0 {
		return false, fmt.Errorf("execmode: kubernetes target but no kubeconfig material mounted")
	}
	cfg, err := clientcmd.RESTConfigFromKubeConfig(m.Kubeconfig)
	if err != nil {
		return false, fmt.Errorf("execmode: parse kubeconfig: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return false, fmt.Errorf("execmode: target clientset: %w", err)
	}

	ns := p.Namespace
	if ns == "" {
		ns = segmentNS
	}
	builder := &executor.JobBuilder{
		GitImage:             envOr("SDP_JOB_IMAGE_GIT", executor.DefaultGitImage),
		ArtifactImage:        envOr("SDP_JOB_IMAGE_ARTIFACT", executor.DefaultArtifactImage),
		HelmImage:            envOr("SDP_JOB_IMAGE_HELM", executor.DefaultHelmImage),
		KubectlImage:         envOr("SDP_JOB_IMAGE_KUBECTL", executor.DefaultKubectlImage),
		HubBaseURL:           envOr("SDP_HUB_BASE_URL", "https://hub.sdp-workflow.svc:8080"),
		HubCABundle:          string(m.CAPEM),
		HardenTaskContainers: envOr("SDP_TASK_HARDEN", "true") != "false",
	}
	if builder.HubCABundle != "" {
		if err := ensureHubCAConfigMap(ctx, clientset, ns, builder.HubCABundle); err != nil {
			return false, fmt.Errorf("execmode: hub CA configmap: %w", err)
		}
	}

	summary := newTaskSummary(p.Spec.Tasks, p.ResumeFrom...)
	paused := false
	for {
		batch, gatePaused, nerr := nextReady(p.Spec.Tasks, summary)
		if nerr != nil {
			for _, t := range p.Spec.Tasks {
				summary.failIfPending(t.Name, "upstream dependency failed")
			}
			break
		}
		if len(batch) == 0 {
			paused = gatePaused
			break
		}
		// The target API is the concurrency boundary. Keep one Job per task
		// observable and cancellable rather than fanning out inside the base Job.
		for _, task := range batch {
			runTargetTask(ctx, clientset, builder, p, ns, task, summary, cb)
		}
	}

	phase := sdpv1alpha1.PipelineRunSucceeded
	msg := "segment complete"
	if summary.failedAny() {
		phase = sdpv1alpha1.PipelineRunFailed
		msg = "segment failed"
	} else if paused {
		phase = sdpv1alpha1.PipelineRunRunning
		msg = "paused at approval gate"
	}
	return paused, cb.Send(sdpv1alpha1.MessageStatusUpdate, summary.statusFrame(p, phase, msg))
}

// runTargetTask creates one target-cluster Job from the shared JobBuilder,
// waits for its verdict, deletes it, and refluxes the task phase. A non-zero
// Job outcome is a task failure; hub orchestrator owns retries via ResumeFrom.
func runTargetTask(ctx context.Context, clientset kubernetes.Interface, builder *executor.JobBuilder, p sdpv1alpha1.ApplyPipelineRunPayload, ns string, task sdpv1alpha1.PipelineTaskSpec, summary *runSummary, cb *CallbackClient) {
	job := builder.Build(syntheticTaskRun(p, ns, task))
	defer func() {
		_ = clientset.BatchV1().Jobs(ns).Delete(ctx, job.Name, metav1.DeleteOptions{})
	}()
	// A rerun segment reuses the deterministic name; clear the old Job first
	// so a completed predecessor cannot be mistaken for this attempt.
	_ = clientset.BatchV1().Jobs(ns).Delete(ctx, job.Name, metav1.DeleteOptions{})
	if _, err := clientset.BatchV1().Jobs(ns).Create(ctx, job, metav1.CreateOptions{}); err != nil {
		summary.failIfPending(task.Name, fmt.Sprintf("create task job: %v", err))
		reportTaskFrame(p, summary, cb, task.Name)
		return
	}

	deadlineCtx := ctx
	cancel := func() {}
	if task.TimeoutSeconds > 0 {
		deadlineCtx, cancel = context.WithTimeout(ctx, time.Duration(task.TimeoutSeconds)*time.Second)
	}
	defer cancel()

	for {
		select {
		case <-deadlineCtx.Done():
			summary.failIfPending(task.Name, "task job timed out or cancelled")
			reportTaskFrame(p, summary, cb, task.Name)
			return
		case <-time.After(pollInterval):
		}
		current, err := clientset.BatchV1().Jobs(ns).Get(deadlineCtx, job.Name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				summary.failIfPending(task.Name, "task job disappeared before reporting a verdict")
				reportTaskFrame(p, summary, cb, task.Name)
				return
			}
			continue
		}
		if current.Status.Succeeded > 0 {
			summary.succeed(task.Name)
			reportTaskFrame(p, summary, cb, task.Name)
			return
		}
		if current.Status.Failed > 0 {
			summary.failIfPending(task.Name, fmt.Sprintf("task job failed (%d)", current.Status.Failed))
			reportTaskFrame(p, summary, cb, task.Name)
			return
		}
	}
}

func reportTaskFrame(p sdpv1alpha1.ApplyPipelineRunPayload, summary *runSummary, cb *CallbackClient, task string) {
	phase := sdpv1alpha1.PipelineRunRunning
	if summary.failedAny() {
		phase = sdpv1alpha1.PipelineRunFailed
	}
	if err := cb.Send(sdpv1alpha1.MessageStatusUpdate, summary.statusFrame(p, phase, summary.messageFor(task))); err != nil {
		log.Printf("execmode: task status report for %q failed: %v", task, err)
	}
}

// syntheticTaskRun gives JobBuilder the same TaskRun shape the controller used
// to construct from a CR — without ever writing that CR to the target cluster.
func syntheticTaskRun(p sdpv1alpha1.ApplyPipelineRunPayload, ns string, task sdpv1alpha1.PipelineTaskSpec) *sdpv1alpha1.TaskRun {
	repo := task.Repo
	if repo == nil {
		repo = p.Spec.Repo
	}
	return &sdpv1alpha1.TaskRun{
		ObjectMeta: metav1.ObjectMeta{
			Name:      taskJobName(p, task),
			Namespace: ns,
		},
		Spec: sdpv1alpha1.TaskRunSpec{
			PipelineRunRef:     p.Name,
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
			Namespace:          ns,
			ServiceAccountName: p.Spec.ServiceAccountName,
			RetryPolicy:        task.RetryPolicy,
			TimeoutSeconds:     task.TimeoutSeconds,
			ReleaseSpec:        task.ReleaseSpec,
			// Canary is hub-owned in S3; the task Job runs the plain release.
			RolloutSpec: nil,
			Params:      p.Spec.Params,
			Privileged:  task.Privileged,
			HubRunID:    p.RunID,
			HubRunToken: p.RunToken,
		},
	}
}

func taskJobName(p sdpv1alpha1.ApplyPipelineRunPayload, task sdpv1alpha1.PipelineTaskSpec) string {
	seed := p.RunID
	if len(seed) > 8 {
		seed = seed[:8]
	}
	return fmt.Sprintf("sdp-task-%s-%s", seed, sanitizeName(task.Name))
}

func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	for strings.Contains(out, "--") {
		out = strings.ReplaceAll(out, "--", "-")
	}
	if out == "" {
		return "task"
	}
	if len(out) > 40 {
		out = out[:40]
	}
	return out
}

func ensureHubCAConfigMap(ctx context.Context, clientset kubernetes.Interface, ns, bundle string) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: executor.HubCAConfigMapName, Namespace: ns},
		Data:       map[string]string{executor.HubCAKey: bundle},
	}
	_, err := clientset.CoreV1().ConfigMaps(ns).Get(ctx, executor.HubCAConfigMapName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = clientset.CoreV1().ConfigMaps(ns).Create(ctx, cm, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	_, err = clientset.CoreV1().ConfigMaps(ns).Update(ctx, cm, metav1.UpdateOptions{})
	return err
}
