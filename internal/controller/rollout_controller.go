// RolloutReconciler implements progressive delivery (canary) for Release tasks.
// For each Rollout CR (created by the TaskRun controller) it manages a stable
// Deployment (WorkloadRef, StableImage) and a canary Deployment
// (WorkloadRef-canary, CanaryImage) behind a single SDP-managed Service, then
// walks the canary Steps — scaling the canary replica count to each step's
// weight, waiting for the canary pods to become Ready, and advancing. A
// canary Deployment that fails to make progress triggers an automatic
// rollback to 0% canary weight.
package controller

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/canary"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/health"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/metrics"
)

// PrometheusEndpoint is the base URL used to evaluate PrometheusQuery health
// checks. It's set from the environment by cmd/runner/main.go. When empty, a
// PrometheusQuery check is treated as "not yet evaluable" (the rollout holds
// at its current weight rather than advancing blind).
var PrometheusEndpoint string

// defaultRolloutReplicas is the replica count used for the stable workload
// when the RolloutSpec doesn't carry an explicit count (the runner never
// sees the live Deployment's replica count in M1).
const defaultRolloutReplicas int32 = 2

const (
	appLabel         = "app"
	roleLabel        = "sdp.io/role"
	roleStable       = "stable"
	roleCanary       = "canary"
	rolloutLabel     = "sdp.io/rollout"
	managedByLabel   = "sdp.io/managed"
	managedByRollout = "rollout"
)

// Operator control intent lives in Rollout.Spec.DesiredAction (written only
// by the dispatch handler). The legacy annotation keys are defined together
// in api/v1alpha1 and are read here only as a compatibility fallback.

// RolloutReconciler is registered with the manager in cmd/runner/main.go.
type RolloutReconciler struct {
	client.Client
}

// commitStatus writes only the Status subresource through a freshly-read copy.
// Spec and metadata Patches mutate the server copy and bump resourceVersion;
// writing Status through the stale in-memory object would conflict. A fresh
// read keeps the write on the latest version and keeps Status independent of
// any Spec write in the same reconcile.
func (r *RolloutReconciler) commitStatus(ctx context.Context, ro *sdpv1alpha1.Rollout) error {
	var fresh sdpv1alpha1.Rollout
	if err := r.Get(ctx, client.ObjectKey{Namespace: ro.Namespace, Name: ro.Name}, &fresh); err != nil {
		return err
	}
	fresh.Status = *ro.Status.DeepCopy()
	return r.Status().Update(ctx, &fresh)
}

// patchRollout mutates Spec/metadata on a deep copy so the API response cannot
// overwrite in-memory Status fields. Status is observation and is written only
// through commitStatus. Callers must not rely on ro reflecting a Spec mutation
// after this call; the next reconcile re-reads it from the server.
func (r *RolloutReconciler) patchRollout(ctx context.Context, ro *sdpv1alpha1.Rollout, mutate func(*sdpv1alpha1.Rollout)) error {
	patch := ro.DeepCopy()
	mutate(patch)
	return r.Patch(ctx, patch, client.MergeFrom(ro))
}

func (r *RolloutReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var ro sdpv1alpha1.Rollout
	if err := r.Get(ctx, req.NamespacedName, &ro); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Initialize status on first sight.
	if ro.Status.Phase == "" {
		ro.Status.Phase = sdpv1alpha1.RolloutProgressing
		ro.Status.CurrentStepIndex = 0
		ro.Status.CurrentWeight = 0
		now := metav1.Now()
		ro.Status.StartTime = &now
	}

	// Operator control intent is consumed here. Spec.DesiredAction is the
	// single write path; the legacy action annotation is read only when the
	// Spec field is empty. One-shot commands are cleared after being applied.
	if acted, err := r.applyDesiredAction(ctx, &ro); err != nil || acted {
		return ctrl.Result{RequeueAfter: healthCheckInterval}, err
	}

	// Terminal hold (compatibility): a rollback annotation left by an older
	// runner pins the canary at 0%. New commands set Status.Phase = RolledBack
	// in applyDesiredAction and are held by the terminal-phase branch below.
	if ro.Annotations[sdpv1alpha1.AnnRolloutAborted] == "true" {
		total := r.ensureWorkload(ctx, &ro)
		canaryDep := r.ensureCanary(ctx, &ro, total)
		r.applyDecision(ctx, &ro, canary.Decision{
			Phase:          sdpv1alpha1.RolloutRolledBack,
			CurrentWeight:  0,
			CanaryReplicas: 0,
			StableReplicas: total,
			Message:        "rolled back by operator",
		}, canaryDep, total)
		ro.Status.Phase = sdpv1alpha1.RolloutRolledBack
		ro.Status.CurrentWeight = 0
		ro.Status.CanaryReplicas = 0
		ro.Status.StableReplicas = total
		now := metav1.Now()
		if ro.Status.CompletionTime == nil {
			ro.Status.CompletionTime = &now
		}
		clearPauseTiming(&ro)
		return ctrl.Result{}, r.commitStatus(ctx, &ro)
	}

	// Paused hold: a persistent Pause intent (or the legacy annotation) keeps
	// the rollout at its observed step/weight until a promote/rollback.
	if ro.Spec.DesiredAction == sdpv1alpha1.RolloutActionPause ||
		(ro.Spec.DesiredAction == "" && ro.Annotations[sdpv1alpha1.AnnRolloutPaused] == "true") {
		total := r.ensureWorkload(ctx, &ro)
		canaryDep := r.ensureCanary(ctx, &ro, total)
		weight := ro.Status.CurrentWeight
		r.applyDecision(ctx, &ro, canary.Decision{
			Phase:            sdpv1alpha1.RolloutPaused,
			CurrentStepIndex: ro.Status.CurrentStepIndex,
			CurrentWeight:    weight,
			CanaryReplicas:   weightReplicas(weight, total),
			StableReplicas:   total - weightReplicas(weight, total),
			Message:          "paused by operator",
		}, canaryDep, total)
		ro.Status.Phase = sdpv1alpha1.RolloutPaused
		ro.Status.Message = "paused by operator"
		return ctrl.Result{RequeueAfter: healthCheckInterval}, r.commitStatus(ctx, &ro)
	}

	// Terminal hold (decision #7): Failed / RolledBack are end states. A
	// later reconcile must not resume the step walk ("scaling to weight"
	// would resurrect a rolled-back rollout); recovery requires a new
	// Rollout. Keep the last applied weights and stop evaluating.
	if ro.Status.Phase == sdpv1alpha1.RolloutFailed || ro.Status.Phase == sdpv1alpha1.RolloutRolledBack {
		return ctrl.Result{}, nil
	}

	// Timed step pause: the entry clock lives in Status. It is stamped there
	// on first entry; a pre-existing pause-start annotation is migrated into
	// Status once and then left untouched.
	if step := currentStep(&ro); step != nil && step.Pause != nil && step.Pause.Duration != nil {
		if ro.Status.PauseStartTime == nil {
			migrated := false
			if idx, startedAt, ok := canary.ParsePauseStart(ro.Annotations[canary.PauseStartAnnotation]); ok &&
				idx == ro.Status.CurrentStepIndex {
				started := metav1.NewTime(startedAt)
				ro.Status.PauseStartTime = &started
				ro.Status.PauseStepIndex = idx
				migrated = true
			} else {
				now := metav1.Now()
				ro.Status.PauseStartTime = &now
				ro.Status.PauseStepIndex = ro.Status.CurrentStepIndex
			}
			if err := r.commitStatus(ctx, &ro); err != nil {
				return ctrl.Result{}, err
			}
			if migrated {
				if err := r.patchRollout(ctx, &ro, func(p *sdpv1alpha1.Rollout) {
					delete(p.Annotations, canary.PauseStartAnnotation)
				}); err != nil {
					return ctrl.Result{}, err
				}
			}
			return ctrl.Result{RequeueAfter: step.Pause.Duration.Duration}, nil
		}
	} else {
		clearPauseTiming(&ro)
	}

	total := r.ensureWorkload(ctx, &ro)

	canaryDep := r.ensureCanary(ctx, &ro, total)
	canaryReady, canaryDesired := canaryReplicaState(canaryDep)

	// Health gate: PodReady readiness is the baseline; HTTPProbe /
	// PrometheusQuery add an active check (B-05). The result flows into the
	// canary engine so it won't advance a step the canary hasn't actually
	// passed.
	healthy := canaryReady >= canaryDesired && canaryDesired > 0
	// Pace the active probe: event-driven reconciles (Owns Deployment/Service)
	// fire repeatedly while Deployments churn during a scale transition, and
	// endpoints are transiently empty (terminating pods removed, replacement
	// pods not ready yet). Without pacing that one-second window counts as
	// several "consecutive" failures and trips an instant rollback — failures
	// may only accumulate at the health-check interval.
	probed := false
	if ro.Status.LastHealthCheckTime == nil || time.Since(ro.Status.LastHealthCheckTime.Time) >= healthCheckInterval {
		healthy = canaryHealthy(&ro, canaryReady, canaryDesired, healthy)
		probed = true
	}

	// Auto-rollback: a canary Deployment that can't make progress (image pull
	// error, crashloop, etc.) is a hard failure regardless of weight.
	if canaryDeploymentHasReplicaFailure(canaryDep) && ro.Spec.AutoRollback {
		decision := canary.RollbackDecision(&ro, total)
		r.applyDecision(ctx, &ro, decision, canaryDep, total)
		ro.Status.Phase = sdpv1alpha1.RolloutRolledBack
		now := metav1.Now()
		ro.Status.CompletionTime = &now
		clearPauseTiming(&ro)
		metrics.Alert("rollout", ro.Name, "canary replica failure")
		if err := r.commitStatus(ctx, &ro); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	decision := canary.Evaluate(&ro, canaryReady, canaryDesired, total, healthy)
	if decision.CurrentStepIndex != ro.Status.CurrentStepIndex {
		clearPauseTiming(&ro)
	}
	r.applyDecision(ctx, &ro, decision, canaryDep, total)

	ro.Status.Phase = decision.Phase
	ro.Status.CurrentStepIndex = decision.CurrentStepIndex
	ro.Status.CurrentWeight = decision.CurrentWeight
	ro.Status.StableReplicas = decision.StableReplicas
	ro.Status.CanaryReplicas = decision.CanaryReplicas
	ro.Status.ConsecutiveFailures = decision.ConsecutiveFailures
	ro.Status.Message = decision.Message
	now := metav1.Now()
	if probed {
		ro.Status.LastHealthCheckTime = &now
	}
	if (decision.Phase == sdpv1alpha1.RolloutHealthy || decision.Phase == sdpv1alpha1.RolloutFailed ||
		decision.Phase == sdpv1alpha1.RolloutRolledBack) && ro.Status.CompletionTime == nil {
		ro.Status.CompletionTime = &now
	}
	metrics.SetRolloutWeight(decision.CurrentWeight)
	if decision.Phase == sdpv1alpha1.RolloutDegraded || decision.Phase == sdpv1alpha1.RolloutRollingBack ||
		decision.Phase == sdpv1alpha1.RolloutFailed || decision.Phase == sdpv1alpha1.RolloutRolledBack {
		metrics.Alert("rollout", ro.Name, decision.Message)
	}

	if err := r.commitStatus(ctx, &ro); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: decision.RequeueAfter}, nil
}

// applyDecision scales the stable/canary Deployments to match the decision
// and ensures an SDP-managed Service routes to both.
func (r *RolloutReconciler) applyDecision(ctx context.Context, ro *sdpv1alpha1.Rollout, d canary.Decision, canaryDep *appsv1.Deployment, total int32) {
	stable := r.getStable(ctx, ro)
	if stable != nil {
		r.scaleDeployment(ctx, stable, d.StableReplicas)
	}
	if canaryDep != nil {
		r.scaleDeployment(ctx, canaryDep, d.CanaryReplicas)
	}
	_ = r.ensureService(ctx, ro, stable)
	r.ensureCanaryIngress(ctx, ro, d.CurrentWeight)
}

// ensureWorkload makes sure the stable Deployment exists and returns the
// effective total replica count. Resolution order (B-06 — prefer the real
// replica count over the historical constant 2):
//  1. RolloutSpec.Replicas, if set by the hub;
//  2. the live stable Deployment's spec.replicas, if it already exists;
//  3. defaultRolloutReplicas.
func (r *RolloutReconciler) ensureWorkload(ctx context.Context, ro *sdpv1alpha1.Rollout) int32 {
	var liveReplicas *int32
	dep := r.getStable(ctx, ro)
	if dep != nil && dep.Spec.Replicas != nil {
		liveReplicas = dep.Spec.Replicas
	}
	total := resolveTotalReplicas(ro.Spec.Replicas, liveReplicas)
	if dep == nil {
		stable := r.buildStable(ro, total)
		if err := controllerutil.SetControllerReference(ro, stable, r.Scheme()); err != nil {
			log.Printf("rollout: set owner on stable failed: %v", err)
		}
		if err := r.Create(ctx, stable); err != nil && !apierrors.IsAlreadyExists(err) {
			log.Printf("rollout: create stable failed: %v", err)
		}
	}
	return total
}

// resolveTotalReplicas is the pure resolution step behind ensureWorkload so
// it can be unit-tested without a cluster (B-06).
func resolveTotalReplicas(specReplicas, liveReplicas *int32) int32 {
	if specReplicas != nil {
		return *specReplicas
	}
	if liveReplicas != nil {
		return *liveReplicas
	}
	return defaultRolloutReplicas
}

func (r *RolloutReconciler) getStable(ctx context.Context, ro *sdpv1alpha1.Rollout) *appsv1.Deployment {
	var dep appsv1.Deployment
	key := client.ObjectKey{Namespace: ro.Namespace, Name: ro.Spec.WorkloadRef}
	if err := r.Get(ctx, key, &dep); err != nil {
		return nil
	}
	return &dep
}

// buildStable constructs the stable Deployment. The stable and canary
// Deployments must not overlap selectors in either direction — the deployment
// controller skips syncing any newer Deployment whose selector matches the
// other's pod template labels — so each workload pins its own role value in
// both its selector and its pod template. The shared app label is kept on
// both pod templates so the single <workload>-sdp Service routes to both.
func (r *RolloutReconciler) buildStable(ro *sdpv1alpha1.Rollout, replicas int32) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ro.Spec.WorkloadRef,
			Namespace: ro.Namespace,
			Labels: map[string]string{
				appLabel:       ro.Spec.WorkloadRef,
				roleLabel:      roleStable,
				rolloutLabel:   ro.Spec.WorkloadRef,
				managedByLabel: managedByRollout,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{appLabel: ro.Spec.WorkloadRef, roleLabel: roleStable}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{appLabel: ro.Spec.WorkloadRef, roleLabel: roleStable}},
				Spec: corev1.PodSpec{
					Containers:       []corev1.Container{{Name: "app", Image: ro.Spec.StableImage}},
					ImagePullSecrets: rolloutPullSecrets(),
				},
			},
		},
	}
}

func (r *RolloutReconciler) ensureCanary(ctx context.Context, ro *sdpv1alpha1.Rollout, total int32) *appsv1.Deployment {
	name := ro.Spec.WorkloadRef + "-canary"
	var dep appsv1.Deployment
	err := r.Get(ctx, client.ObjectKey{Namespace: ro.Namespace, Name: name}, &dep)
	if err == nil {
		return &dep
	}
	if !apierrors.IsNotFound(err) {
		log.Printf("rollout: get canary failed: %v", err)
		return nil
	}
	dep = *buildCanary(ro)
	if err := controllerutil.SetControllerReference(ro, &dep, r.Scheme()); err != nil {
		log.Printf("rollout: set owner on canary failed: %v", err)
	}
	if err := r.Create(ctx, &dep); err != nil && !apierrors.IsAlreadyExists(err) {
		log.Printf("rollout: create canary failed: %v", err)
		return nil
	}
	return &dep
}

// buildCanary constructs the canary Deployment. Its selector and pod template
// carry the canary role value, disjoint from the stable Deployment's
// selector/template in both directions (see buildStable); the shared app
// label keeps the single <workload>-sdp Service routing to both.
func buildCanary(ro *sdpv1alpha1.Rollout) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ro.Spec.WorkloadRef + "-canary",
			Namespace: ro.Namespace,
			Labels: map[string]string{
				appLabel:       ro.Spec.WorkloadRef,
				roleLabel:      roleCanary,
				rolloutLabel:   ro.Spec.WorkloadRef,
				managedByLabel: managedByRollout,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: int32Ptr(0),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{appLabel: ro.Spec.WorkloadRef, roleLabel: roleCanary}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{appLabel: ro.Spec.WorkloadRef, roleLabel: roleCanary}},
				Spec: corev1.PodSpec{
					Containers:       []corev1.Container{{Name: "app", Image: ro.Spec.CanaryImage}},
					ImagePullSecrets: rolloutPullSecrets(),
				},
			},
		},
	}
}

// ensureService creates a single ClusterIP Service that selects both the
// stable and canary pods (shared app label), so traffic splits by replica
// ratio — the DeploymentWeight routing mechanism. IngressCanary routing is
// recorded but, in M1, falls back to the same replica split (a dedicated
// canary Ingress resource is a documented follow-up).
func (r *RolloutReconciler) ensureService(ctx context.Context, ro *sdpv1alpha1.Rollout, stable *appsv1.Deployment) *corev1.Service {
	name := ro.Spec.WorkloadRef + "-sdp"
	var svc corev1.Service
	err := r.Get(ctx, client.ObjectKey{Namespace: ro.Namespace, Name: name}, &svc)
	if err == nil {
		return &svc
	}
	if !apierrors.IsNotFound(err) {
		return nil
	}
	targetPort := resolveServiceTargetPort(stable, rolloutSvcTargetPortEnv())
	svc = corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ro.Namespace,
			Labels: map[string]string{
				rolloutLabel:   ro.Spec.WorkloadRef,
				managedByLabel: managedByRollout,
			},
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: map[string]string{appLabel: ro.Spec.WorkloadRef},
			Ports: []corev1.ServicePort{
				{Name: "http", Port: 80, TargetPort: intstr.FromInt(int(targetPort))},
			},
		},
	}
	if err := controllerutil.SetControllerReference(ro, &svc, r.Scheme()); err != nil {
		log.Printf("rollout: set owner on service failed: %v", err)
	}
	if err := r.Create(ctx, &svc); err != nil && !apierrors.IsAlreadyExists(err) {
		log.Printf("rollout: create service failed: %v", err)
		return nil
	}
	return &svc
}

// rolloutSvcTargetPortEnv reads the SDP_ROLLOUT_SVC_TARGET_PORT override
// (chart values rollout.serviceTargetPort); 0 when unset or invalid.
func rolloutSvcTargetPortEnv() int32 {
	v := os.Getenv("SDP_ROLLOUT_SVC_TARGET_PORT")
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0
	}
	return int32(n)
}

// rolloutImagePullSecretEnv reads the optional SDP_ROLLOUT_IMAGE_PULL_SECRET
// (chart values rollout.imagePullSecret). Private registries (e.g. SWR, a
// hardened harbor) reject anonymous pulls; the generated stable/canary
// Deployments must carry the pull secret in their Pod spec, not rely on the
// target namespace's default ServiceAccount being patched after creation —
// the run namespace is created dynamically by the runner itself. Empty means
// no credentials (public registry), preserving the previous behavior.
func rolloutImagePullSecretEnv() string {
	return strings.TrimSpace(os.Getenv("SDP_ROLLOUT_IMAGE_PULL_SECRET"))
}

// rolloutPullSecrets returns the PodSpec imagePullSecrets for generated
// canary workloads: one entry when a secret is configured, nil otherwise.
func rolloutPullSecrets() []corev1.LocalObjectReference {
	if name := rolloutImagePullSecretEnv(); name != "" {
		return []corev1.LocalObjectReference{{Name: name}}
	}
	return nil
}

// resolveServiceTargetPort decides the <workload>-sdp Service targetPort:
// env override (SDP_ROLLOUT_SVC_TARGET_PORT) > the stable workload's declared
// container port > fallback 8080. 8080 is only a fallback, not a convention —
// apps listen on arbitrary ports and a hardcoded value both collides with
// other services and breaks health probing for anything else.
func resolveServiceTargetPort(stable *appsv1.Deployment, envPort int32) int32 {
	if envPort > 0 {
		return envPort
	}
	if stable != nil {
		for _, c := range stable.Spec.Template.Spec.Containers {
			if len(c.Ports) > 0 {
				return c.Ports[0].ContainerPort
			}
		}
	}
	return 8080
}

// currentStep returns the step the status is currently walking, or nil when
// all steps are consumed.
func currentStep(ro *sdpv1alpha1.Rollout) *sdpv1alpha1.CanaryStep {
	idx := int(ro.Status.CurrentStepIndex)
	if idx >= 0 && idx < len(ro.Spec.Steps) {
		return &ro.Spec.Steps[idx]
	}
	return nil
}

// clearPauseTiming drops the timed-pause clock from Status. It runs when the
// step walk leaves the timed pause and when promote/rollback changes the step,
// so a clock from an earlier pause cannot carry into a later one.
func clearPauseTiming(ro *sdpv1alpha1.Rollout) {
	ro.Status.PauseStartTime = nil
	ro.Status.PauseStepIndex = 0
}

func (r *RolloutReconciler) scaleDeployment(ctx context.Context, dep *appsv1.Deployment, replicas int32) {
	if dep.Spec.Replicas != nil && *dep.Spec.Replicas == replicas {
		return
	}
	// Merge patch (not Update): the deployment controller rewrites status
	// constantly, so a read-modify-write Update almost always loses the
	// resourceVersion race and the scale silently never lands.
	base := dep.DeepCopy()
	dep.Spec.Replicas = int32Ptr(replicas)
	if err := r.Patch(ctx, dep, client.MergeFrom(base)); err != nil {
		log.Printf("rollout: scale %s failed: %v", dep.Name, err)
	}
}

// ensureCanaryIngress creates (or updates) a dedicated canary Ingress for
// IngressCanary traffic routing, annotated with the current canary weight
// (ingress-nginx style). M1 still performs the real traffic split via
// DeploymentWeight replica ratio (a canary Ingress alone can't split without
// a matching primary Ingress and host), so this resource is the documented
// B-04 deliverable: it exists and tracks weight, and operators can wire the
// primary Ingress to the same host to activate precise percentage routing.
// It's a no-op unless TrafficRouting.Type == IngressCanary (and the
// canary-ingress feature flag is on).
func (r *RolloutReconciler) ensureCanaryIngress(ctx context.Context, ro *sdpv1alpha1.Rollout, weight int32) {
	if ro.Spec.TrafficRouting.Type != sdpv1alpha1.TrafficRoutingIngressCanary {
		return
	}
	if !metrics.CanaryIngressEnabled {
		return
	}
	name := ro.Spec.WorkloadRef + "-sdp-canary"
	host := fmt.Sprintf("%s.sdp.local", ro.Spec.WorkloadRef)
	path := ro.Spec.TrafficRouting.IngressRef
	if path == "" {
		path = "/"
	}
	annotations := map[string]string{
		"kubernetes.io/ingress.class":               "nginx",
		"nginx.ingress.kubernetes.io/canary":        "true",
		"nginx.ingress.kubernetes.io/canary-weight": fmt.Sprintf("%d", weight),
	}
	var ing networkingv1.Ingress
	err := r.Get(ctx, client.ObjectKey{Namespace: ro.Namespace, Name: name}, &ing)
	if apierrors.IsNotFound(err) {
		ing = networkingv1.Ingress{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: ro.Namespace,
				Labels: map[string]string{
					rolloutLabel:   ro.Spec.WorkloadRef,
					managedByLabel: managedByRollout,
				},
				Annotations: annotations,
			},
			Spec: canaryIngressSpec(host, path, ro.Spec.WorkloadRef, ro.Namespace),
		}
		if err := controllerutil.SetControllerReference(ro, &ing, r.Scheme()); err != nil {
			log.Printf("rollout: set owner on canary ingress failed: %v", err)
		}
		if err := r.Create(ctx, &ing); err != nil && !apierrors.IsAlreadyExists(err) {
			log.Printf("rollout: create canary ingress failed: %v", err)
		}
		return
	}
	if err != nil {
		log.Printf("rollout: get canary ingress failed: %v", err)
		return
	}
	// Update weight in place (keep host/path stable).
	base := ing.DeepCopy()
	if ing.Annotations == nil {
		ing.Annotations = map[string]string{}
	}
	ing.Annotations["nginx.ingress.kubernetes.io/canary-weight"] = fmt.Sprintf("%d", weight)
	if err := r.Patch(ctx, &ing, client.MergeFrom(base)); err != nil {
		log.Printf("rollout: patch canary ingress weight failed: %v", err)
	}
}

func canaryIngressSpec(host, path, workloadRef, namespace string) networkingv1.IngressSpec {
	prefix := networkingv1.PathTypePrefix
	return networkingv1.IngressSpec{
		Rules: []networkingv1.IngressRule{
			{
				Host: host,
				IngressRuleValue: networkingv1.IngressRuleValue{
					HTTP: &networkingv1.HTTPIngressRuleValue{
						Paths: []networkingv1.HTTPIngressPath{
							{
								Path:     path,
								PathType: &prefix,
								Backend: networkingv1.IngressBackend{
									Service: &networkingv1.IngressServiceBackend{
										Name: workloadRef + "-sdp",
										Port: networkingv1.ServiceBackendPort{Number: 80},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

func (r *RolloutReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&sdpv1alpha1.Rollout{}).
		Owns(&appsv1.Deployment{}). // Deployment status changes trigger re-eval
		Owns(&corev1.Service{}).
		Owns(&networkingv1.Ingress{}). // canary Ingress (B-04) GCs with the Rollout
		// D-01 修复：同进程重建 manager 需跳过 controller 名唯一校验（见
		// pipelinerun_controller.go 详注）。
		WithOptions(controller.Options{SkipNameValidation: &skipNameValidation}).
		Complete(r)
}

// --- helpers ---

// applyDesiredAction consumes the operator control intent. The single write
// path is Rollout.Spec.DesiredAction; the legacy action annotation is read
// only as a compatibility fallback. It returns true when it applied an
// action (Status was written), so the caller requeues and the hold branches
// take over on the next pass.
func (r *RolloutReconciler) applyDesiredAction(ctx context.Context, ro *sdpv1alpha1.Rollout) (bool, error) {
	intent := ro.Spec.DesiredAction
	specDriven := intent != ""
	operator := ro.Spec.DesiredActionOperator

	// Compatibility read: a stale annotation left by an older sender is
	// cleared, and only consulted when the Spec field carries no intent.
	// No new intent is ever written as an annotation here.
	legacyAction := ro.Annotations[sdpv1alpha1.AnnRolloutAction]
	legacyOperator := ro.Annotations[sdpv1alpha1.AnnRolloutOperator]
	if legacyAction != "" {
		if err := r.patchRollout(ctx, ro, func(p *sdpv1alpha1.Rollout) {
			delete(p.Annotations, sdpv1alpha1.AnnRolloutAction)
			delete(p.Annotations, sdpv1alpha1.AnnRolloutOperator)
		}); err != nil {
			return true, err
		}
		if !specDriven {
			intent = sdpv1alpha1.RolloutAction(legacyAction)
			operator = legacyOperator
		}
	}
	if intent == "" {
		return false, nil
	}

	by := " by operator"
	if operator != "" {
		by = " by " + operator
	}

	// Each intent handler mutates ro and returns (commit, err): commit=false
	// means "nothing to persist" (applyDesiredAction returns false, nil
	// without a status write); commit=true means commitStatus then return.
	var (
		commit bool
		actErr error
	)
	switch intent {
	case sdpv1alpha1.RolloutActionPause:
		commit, actErr = r.applyPauseIntent(ctx, ro, specDriven, operator, by)
	case sdpv1alpha1.RolloutActionPromote:
		commit, actErr = r.applyPromoteIntent(ctx, ro, specDriven, by)
	case sdpv1alpha1.RolloutActionRollback:
		commit, actErr = r.applyRollbackIntent(ctx, ro, specDriven, by)
	default:
		commit, actErr = r.applyUnknownIntent(ctx, ro, intent, specDriven)
	}
	if actErr != nil {
		return true, actErr
	}
	if !commit {
		return false, nil
	}
	if err := r.commitStatus(ctx, ro); err != nil {
		return true, err
	}
	return true, nil
}

// applyPauseIntent applies the pause desired action. Pause is a persistent
// desired state: keep Spec.DesiredAction so the hold branch keeps the rollout
// at its observed weight.
func (r *RolloutReconciler) applyPauseIntent(ctx context.Context, ro *sdpv1alpha1.Rollout, specDriven bool, operator, by string) (bool, error) {
	if ro.Status.Phase == sdpv1alpha1.RolloutPaused {
		return false, nil // already applied; the hold branch owns it
	}
	if ro.Status.Phase == sdpv1alpha1.RolloutHealthy || ro.Status.Phase == sdpv1alpha1.RolloutDegraded {
		// clearDesiredAction patches Spec; the API response replaces ro with the
		// server's current Status, so set the message only after that write.
		if specDriven {
			if err := r.clearDesiredAction(ctx, ro); err != nil {
				return true, err
			}
		}
		ro.Status.Message = "pause ignored: rollout already " + string(ro.Status.Phase)
		return true, nil
	}
	if !specDriven {
		// Compatibility migration: record the consumed legacy command
		// as the Spec intent. Legacy annotations stay read-only here.
		if err := r.patchRollout(ctx, ro, func(p *sdpv1alpha1.Rollout) {
			p.Spec.DesiredAction = sdpv1alpha1.RolloutActionPause
			p.Spec.DesiredActionOperator = operator
		}); err != nil {
			return true, err
		}
	}
	ro.Status.Phase = sdpv1alpha1.RolloutPaused
	ro.Status.Message = "paused" + by
	return true, nil
}

// applyPromoteIntent advances one step (or to completion when already past
// the last step). A promote on a rolled-back rollout would undo the rollback,
// so it is ignored.
func (r *RolloutReconciler) applyPromoteIntent(ctx context.Context, ro *sdpv1alpha1.Rollout, specDriven bool, by string) (bool, error) {
	if specDriven {
		if err := r.clearDesiredAction(ctx, ro); err != nil {
			return true, err
		}
	}
	if ro.Annotations[sdpv1alpha1.AnnRolloutAborted] == "true" ||
		ro.Status.Phase == sdpv1alpha1.RolloutRolledBack {
		ro.Status.Message = "promote ignored: rollout was rolled back"
		return true, nil
	}
	// Drop the legacy paused flag so the hold branch doesn't re-engage.
	if ro.Annotations[sdpv1alpha1.AnnRolloutPaused] == "true" {
		if err := r.patchRollout(ctx, ro, func(p *sdpv1alpha1.Rollout) {
			delete(p.Annotations, sdpv1alpha1.AnnRolloutPaused)
		}); err != nil {
			return true, err
		}
	}
	clearPauseTiming(ro)
	steps := len(ro.Spec.Steps)
	if int(ro.Status.CurrentStepIndex) >= steps {
		ro.Status.Phase = sdpv1alpha1.RolloutHealthy
		now := metav1.Now()
		if ro.Status.CompletionTime == nil {
			ro.Status.CompletionTime = &now
		}
		ro.Status.Message = "promoted to completion" + by
		return true, nil
	}
	// Advance one step; pre-set the weight to the next step's target
	// so the engine scales straight to it.
	next := ro.Status.CurrentStepIndex + 1
	weight := ro.Status.CurrentWeight
	if int(next) < steps {
		if sw := ro.Spec.Steps[next].SetWeight; sw != nil {
			weight = *sw
		}
	}
	ro.Status.CurrentStepIndex = next
	ro.Status.CurrentWeight = weight
	ro.Status.Phase = sdpv1alpha1.RolloutProgressing
	ro.Status.Message = "promoted" + by
	return true, nil
}

// applyRollbackIntent pins the canary to zero weight via applyDecision and
// marks the rollout RolledBack with a completion stamp.
func (r *RolloutReconciler) applyRollbackIntent(ctx context.Context, ro *sdpv1alpha1.Rollout, specDriven bool, by string) (bool, error) {
	if specDriven {
		if err := r.clearDesiredAction(ctx, ro); err != nil {
			return true, err
		}
	}
	clearPauseTiming(ro)
	total := r.ensureWorkload(ctx, ro)
	canaryDep := r.ensureCanary(ctx, ro, total)
	r.applyDecision(ctx, ro, canary.Decision{
		Phase:          sdpv1alpha1.RolloutRolledBack,
		CurrentWeight:  0,
		CanaryReplicas: 0,
		StableReplicas: total,
		Message:        "rolled back" + by,
	}, canaryDep, total)
	ro.Status.Phase = sdpv1alpha1.RolloutRolledBack
	ro.Status.CurrentWeight = 0
	ro.Status.CanaryReplicas = 0
	ro.Status.StableReplicas = total
	now := metav1.Now()
	if ro.Status.CompletionTime == nil {
		ro.Status.CompletionTime = &now
	}
	ro.Status.Message = "rolled back" + by
	return true, nil
}

// applyUnknownIntent clears a spec-driven unknown action and records why it
// was ignored. clearDesiredAction patches Spec and replaces ro with the
// server's Status; the message is set after that write so it is not
// overwritten.
func (r *RolloutReconciler) applyUnknownIntent(ctx context.Context, ro *sdpv1alpha1.Rollout, intent sdpv1alpha1.RolloutAction, specDriven bool) (bool, error) {
	if specDriven {
		if err := r.clearDesiredAction(ctx, ro); err != nil {
			return true, err
		}
	}
	ro.Status.Message = "ignored unknown rollout action " + string(intent)
	return true, nil
}

// clearDesiredAction resets a one-shot intent after it has been consumed.
// The reconciler is the only writer that clears the field.
func (r *RolloutReconciler) clearDesiredAction(ctx context.Context, ro *sdpv1alpha1.Rollout) error {
	if ro.Spec.DesiredAction == "" && ro.Spec.DesiredActionOperator == "" {
		return nil
	}
	return r.patchRollout(ctx, ro, func(p *sdpv1alpha1.Rollout) {
		p.Spec.DesiredAction = ""
		p.Spec.DesiredActionOperator = ""
	})
}

func weightReplicas(weight, total int32) int32 {
	if total <= 0 {
		return 0
	}
	return int32((int64(weight) * int64(total)) / 100)
}

// canaryHealthy folds the active HealthCheck result into the PodReady
// baseline. podsReady is the replica-readiness gate; for HTTPProbe /
// PrometheusQuery the probe must also pass (B-05). When the probe can't be
// evaluated (no Prometheus endpoint configured) it's treated as not-yet-
// healthy so the rollout holds rather than advancing blind.
func canaryHealthy(ro *sdpv1alpha1.Rollout, canaryReady, canaryDesired int32, podsReady bool) bool {
	if !podsReady {
		return false
	}
	hc := ro.Spec.HealthCheck
	timeout := time.Duration(hc.IntervalSeconds) * time.Second
	switch hc.Type {
	case sdpv1alpha1.HealthCheckHTTPProbe:
		path := hc.HTTPPath
		if path == "" {
			path = "/"
		}
		url := fmt.Sprintf("http://%s-sdp.%s.svc.cluster.local:80%s",
			ro.Spec.WorkloadRef, ro.Namespace, path)
		status, err := health.HTTPProbeErr(url, timeout)
		if err != nil {
			log.Printf("rollout: HTTPProbe %s failed: status=%d err=%v", url, status, err)
		}
		return err == nil
	case sdpv1alpha1.HealthCheckPrometheusQuery:
		if PrometheusEndpoint == "" {
			log.Printf("rollout: PrometheusQuery health check has no endpoint configured; holding")
			return false
		}
		return health.PrometheusQueryOK(PrometheusEndpoint, hc.PrometheusQueryExpr, hc.PrometheusThreshold, timeout)
	default: // PodReady
		return true
	}
}

// healthCheckInterval paces the paused/hold requeue so operator state stays
// reflected (and status fresh) without hot-looping the reconciler.
const healthCheckInterval = 30 * time.Second

func canaryReplicaState(dep *appsv1.Deployment) (ready, desired int32) {
	if dep == nil {
		return 0, 0
	}
	ready = dep.Status.AvailableReplicas
	if dep.Spec.Replicas != nil {
		desired = *dep.Spec.Replicas
	}
	return
}

// canaryDeploymentHasReplicaFailure reports whether the canary Deployment is
// stuck (image pull error / crashloop) — a hard failure that should roll back.
func canaryDeploymentHasReplicaFailure(dep *appsv1.Deployment) bool {
	if dep == nil {
		return false
	}
	for _, c := range dep.Status.Conditions {
		if c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func int32Ptr(v int32) *int32 { return &v }
