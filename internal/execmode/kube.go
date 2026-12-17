package execmode

// kubernetes exec path (RUNNER-INHUB §3.4 step 3, kubernetes 分支): the
// container connects to the TARGET cluster with the mounted kubeconfig,
// installs the platform CRDs idempotently (the runner agent no longer lives
// there, so nothing else guarantees them), creates the PipelineRun CR and
// runs the shared controller stack against the target — reporting flows back
// through the HTTPS callback client. The Job exits when the run reaches a
// terminal phase.

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
	"github.com/rouroumaibing/software-distribution-platform-runner/internal/controller"
	"github.com/rouroumaibing/software-distribution-platform-runner/internal/dispatch"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/executor"
)

//go:embed crds/*.yaml
var crdFS embed.FS

// crdGVR is the apiextensions group-version-resource for CRD installation.
var crdGVR = schema.GroupVersionResource{
	Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions",
}

// pollInterval is the terminal-phase watch cadence. A real watch would be
// tighter but the manager's own reconciles already push status frames; the
// poll only decides when the Job exits, so latency here is exit latency.
const pollInterval = 2 * time.Second

func runKubernetes(ctx context.Context, m *connMaterial, cb *CallbackClient) error {
	p := m.Payload
	if len(m.Kubeconfig) == 0 {
		return fmt.Errorf("execmode: kubernetes target but no kubeconfig material mounted")
	}

	cfg, err := clientcmd.RESTConfigFromKubeConfig(m.Kubeconfig)
	if err != nil {
		return fmt.Errorf("execmode: parse kubeconfig: %w", err)
	}

	if err := ensureCRDs(ctx, cfg); err != nil {
		return fmt.Errorf("execmode: ensure CRDs on target: %w", err)
	}

	scheme := execScheme()
	direct, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("execmode: target client: %w", err)
	}

	// Create the root CR through the same handler the WS track uses — the
	// PipelineRun controller schedules TaskRuns from here on.
	if p.Name == "" {
		return fmt.Errorf("execmode: payload name missing")
	}
	apply := &dispatch.ApplyHandler{Client: direct, TargetName: envTargetID()}
	if err := apply.Handle(mustMarshalApply(&p)); err != nil {
		return fmt.Errorf("execmode: create PipelineRun CR: %w", err)
	}
	log.Printf("execmode: PipelineRun %s/%s ensured on target", p.Namespace, p.Name)

	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("execmode: target clientset: %w", err)
	}

	mgrCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("execmode: manager: %w", err)
	}
	if err := (&controller.PipelineRunReconciler{Client: mgr.GetClient(), Conn: cb, TargetName: envTargetID()}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("execmode: pipeline reconciler: %w", err)
	}
	jobBuilder := &executor.JobBuilder{
		GitImage:      envOr("SDP_JOB_IMAGE_GIT", executor.DefaultGitImage),
		ArtifactImage: envOr("SDP_JOB_IMAGE_ARTIFACT", executor.DefaultArtifactImage),
		HelmImage:     envOr("SDP_JOB_IMAGE_HELM", executor.DefaultHelmImage),
		KubectlImage:  envOr("SDP_JOB_IMAGE_KUBECTL", executor.DefaultKubectlImage),
	}
	if err := (&controller.TaskRunReconciler{
		Client: mgr.GetClient(), JobBuilder: jobBuilder, Conn: cb,
		Clientset: clientset, TargetName: envTargetID(),
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("execmode: taskrun reconciler: %w", err)
	}
	if err := (&controller.RolloutReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("execmode: rollout reconciler: %w", err)
	}
	go func() {
		if err := mgr.Start(mgrCtx); err != nil && mgrCtx.Err() == nil {
			log.Printf("execmode: manager stopped with error: %v", err)
		}
	}()

	// Watch for the terminal phase, then let the Job exit (0 = succeeded).
	// Reconcilers stream every intermediate frame; this poll is the exit
	// trigger plus a safety re-assertion of the final state.
	var deadline time.Time
	if p.Spec.TimeoutSeconds > 0 {
		deadline = time.Now().Add(time.Duration(p.Spec.TimeoutSeconds) * time.Second)
	}
	ns := p.Namespace
	if ns == "" {
		ns = "sdp-run"
	}
	pr := &sdpv1alpha1.PipelineRun{}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
		key := client.ObjectKey{Name: p.Name, Namespace: ns}
		if err := direct.Get(ctx, key, pr); err != nil {
			if !apierrors.IsNotFound(err) {
				log.Printf("execmode: poll PipelineRun: %v", err)
			}
			continue
		}
		switch pr.Status.Phase {
		case sdpv1alpha1.PipelineRunSucceeded, sdpv1alpha1.PipelineRunFailed, sdpv1alpha1.PipelineRunCancelled:
			// The reconciler's FIFO sender may still be flushing; give it a
			// beat, then re-assert the terminal frame so the hub absorbs the
			// state even if the last reconcile frame was dropped.
			time.Sleep(2 * time.Second)
			frame := statusFromCR(&p, pr)
			if err := cb.Send(sdpv1alpha1.MessageStatusUpdate, frame); err != nil {
				log.Printf("execmode: terminal re-assert failed (non-fatal): %v", err)
			}
			if pr.Status.Phase != sdpv1alpha1.PipelineRunSucceeded {
				return fmt.Errorf("run finished in phase %s", pr.Status.Phase)
			}
			return nil
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return fmt.Errorf("run exceeded timeoutSeconds=%d", p.Spec.TimeoutSeconds)
		}
	}
}

// ensureCRDs applies the embedded CRD manifests idempotently: create is
// tolerated as AlreadyExists (then updated once to keep spec versions fresh
// on older targets); every other error fails the Job so the hub's retry
// budget reschedules.
func ensureCRDs(ctx context.Context, cfg *rest.Config) error {
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("dynamic client: %w", err)
	}
	entries, err := crdFS.ReadDir("crds")
	if err != nil {
		return err
	}
	for _, e := range entries {
		raw, err := crdFS.ReadFile("crds/" + e.Name())
		if err != nil {
			return err
		}
		obj := &unstructured.Unstructured{}
		if err := yaml.Unmarshal(raw, &obj.Object); err != nil {
			return fmt.Errorf("parse %s: %w", e.Name(), err)
		}
		_, err = dyn.Resource(crdGVR).Create(ctx, obj, emptyCreateOpts())
		if err == nil {
			log.Printf("execmode: CRD %s created", obj.GetName())
			continue
		}
		if apierrors.IsAlreadyExists(err) {
			_, err = dyn.Resource(crdGVR).Update(ctx, obj, emptyUpdateOpts())
			if err == nil {
				log.Printf("execmode: CRD %s updated", obj.GetName())
				continue
			}
		}
		if err != nil {
			return fmt.Errorf("apply %s: %w", e.Name(), err)
		}
	}
	return nil
}

func statusFromCR(p *sdpv1alpha1.ApplyPipelineRunPayload, pr *sdpv1alpha1.PipelineRun) *sdpv1alpha1.StatusUpdatePayload {
	tasks := make([]sdpv1alpha1.TaskRunStatusSummary, 0, len(pr.Status.Tasks))
	tasks = append(tasks, pr.Status.Tasks...)
	msg := pr.Status.Message
	if msg == "" {
		msg = "terminal phase asserted by exec container"
	}
	return &sdpv1alpha1.StatusUpdatePayload{
		TargetID:             p.RunID, // hub overwrites identity from the token's run
		PipelineRunName:      p.Name,
		PipelineRunNamespace: p.Namespace,
		Phase:                pr.Status.Phase,
		Message:              msg,
		Tasks:                tasks,
	}
}

func execScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = sdpv1alpha1.AddToScheme(s)
	return s
}

func emptyCreateOpts() metav1.CreateOptions { return metav1.CreateOptions{} }

func emptyUpdateOpts() metav1.UpdateOptions { return metav1.UpdateOptions{} }

func envTargetID() string { return os.Getenv("SDP_TARGET_ID") }

func mustMarshalApply(p *sdpv1alpha1.ApplyPipelineRunPayload) []byte {
	raw, err := json.Marshal(p)
	if err != nil {
		panic(fmt.Sprintf("execmode: marshal payload: %v", err)) // in-memory struct, cannot fail
	}
	return raw
}
