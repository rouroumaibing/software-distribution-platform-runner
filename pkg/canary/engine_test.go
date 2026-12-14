package canary

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

func ptrI32(v int32) *int32 { return &v }

func mkRollout() *sdpv1alpha1.Rollout {
	w := int32(50)
	return &sdpv1alpha1.Rollout{
		Spec: sdpv1alpha1.RolloutSpec{
			WorkloadRef: "app",
			StableImage: "s",
			CanaryImage: "c",
			Steps:       []sdpv1alpha1.CanaryStep{{SetWeight: &w}},
			HealthCheck: sdpv1alpha1.HealthCheckSpec{
				Type:             sdpv1alpha1.HealthCheckPodReady,
				IntervalSeconds:  1,
				FailureThreshold: 3,
			},
			TrafficRouting: sdpv1alpha1.TrafficRoutingSpec{Type: sdpv1alpha1.TrafficRoutingDeploymentWeight},
			AutoRollback:   true,
		},
		Status: sdpv1alpha1.RolloutStatus{CurrentStepIndex: 0, CurrentWeight: 0},
	}
}

func TestEvaluateScalingTowardWeight(t *testing.T) {
	ro := mkRollout()
	// First step targets 50; we're at 0 and canary isn't up yet.
	d := Evaluate(ro, 0, 0, 4, true)
	if d.Phase != sdpv1alpha1.RolloutProgressing {
		t.Fatalf("expected Progressing while scaling, got %s", d.Phase)
	}
	if d.CurrentWeight != 50 {
		t.Fatalf("expected target weight 50, got %d", d.CurrentWeight)
	}
}

func TestEvaluateWaitingForPodsReady(t *testing.T) {
	ro := mkRollout()
	ro.Status.CurrentWeight = 50
	// At target weight but pods not ready: just progress, no failure count.
	d := Evaluate(ro, 0, 2, 4, false)
	if d.ConsecutiveFailures != 0 {
		t.Fatalf("pods-not-ready should not increment failures, got %d", d.ConsecutiveFailures)
	}
	if d.Phase != sdpv1alpha1.RolloutProgressing {
		t.Fatalf("expected Progressing, got %s", d.Phase)
	}
}

func TestEvaluateHealthFailureCounts(t *testing.T) {
	ro := mkRollout()
	ro.Status.CurrentWeight = 50
	// Pods ready but probe failing -> failure count increments.
	d := Evaluate(ro, 2, 2, 4, false)
	if d.ConsecutiveFailures != 1 {
		t.Fatalf("expected consecutive failures 1, got %d", d.ConsecutiveFailures)
	}
}

func TestEvaluateHealthFailureTriggersRollback(t *testing.T) {
	ro := mkRollout()
	ro.Status.CurrentWeight = 50
	ro.Status.ConsecutiveFailures = 2 // one more pushes past threshold (3)
	d := Evaluate(ro, 2, 2, 4, false)
	if d.Phase != sdpv1alpha1.RolloutRollingBack {
		t.Fatalf("expected RollingBack past threshold, got %s", d.Phase)
	}
	if d.CanaryReplicas != 0 || d.StableReplicas != 4 {
		t.Fatalf("rollback must send 0 canary / all stable: canary=%d stable=%d",
			d.CanaryReplicas, d.StableReplicas)
	}
}

func TestEvaluateHealthyAdvances(t *testing.T) {
	ro := mkRollout()
	ro.Status.CurrentWeight = 50
	d := Evaluate(ro, 2, 2, 4, true)
	if d.CurrentStepIndex != 1 {
		t.Fatalf("expected to advance to step index 1, got %d", d.CurrentStepIndex)
	}
	if d.Phase != sdpv1alpha1.RolloutProgressing {
		t.Fatalf("expected Progressing (advancing), got %s", d.Phase)
	}
}

func TestEvaluateAllStepsComplete(t *testing.T) {
	ro := mkRollout()
	ro.Status.CurrentStepIndex = 1 // already past the only step
	ro.Status.CurrentWeight = 50
	d := Evaluate(ro, 2, 2, 4, true)
	if d.Phase != sdpv1alpha1.RolloutHealthy {
		t.Fatalf("expected Healthy when steps exhausted, got %s", d.Phase)
	}
}

func TestHTTPProbeHealthCheckType(t *testing.T) {
	// A rollout using HTTPProbe: engine only advances when the probe passes.
	ro := mkRollout()
	ro.Spec.HealthCheck.Type = sdpv1alpha1.HealthCheckHTTPProbe
	ro.Spec.HealthCheck.HTTPPath = "/healthz"
	ro.Status.CurrentWeight = 50
	// Pods ready but healthy=false (probe will be called by the controller;
	// here we simulate a failing probe result).
	d := Evaluate(ro, 2, 2, 4, false)
	if d.ConsecutiveFailures != 1 {
		t.Fatalf("HTTPProbe failure should count, got %d", d.ConsecutiveFailures)
	}
}

func TestTimedPauseHoldsUntilElapsed(t *testing.T) {
	ro := mkRollout()
	ro.Spec.Steps = []sdpv1alpha1.CanaryStep{
		{SetWeight: ptrI32(50)},
		{Pause: &sdpv1alpha1.PauseStep{Duration: &metav1.Duration{Duration: 30 * time.Second}}},
		{SetWeight: ptrI32(100)},
	}
	ro.Status.CurrentStepIndex = 1
	ro.Status.CurrentWeight = 50
	// No Status clock: fresh pause, stays Paused.
	d := Evaluate(ro, 2, 2, 4, true)
	if d.Phase != sdpv1alpha1.RolloutPaused {
		t.Fatalf("fresh pause should stay Paused, got %s", d.Phase)
	}
	if d.RequeueAfter != 30*time.Second {
		t.Fatalf("pause should requeue after its duration, got %v", d.RequeueAfter)
	}
	// An elapsed clock recorded for a different step does not apply.
	elapsed := metav1.NewTime(time.Now().Add(-time.Minute))
	ro.Status.PauseStartTime = &elapsed
	ro.Status.PauseStepIndex = 0
	d = Evaluate(ro, 2, 2, 4, true)
	if d.Phase != sdpv1alpha1.RolloutPaused {
		t.Fatalf("cross-step clock must not advance the pause, got %s", d.Phase)
	}
	// Elapsed clock for this step but unhealthy: must not advance.
	ro.Status.PauseStepIndex = 1
	d = Evaluate(ro, 2, 2, 4, false)
	if d.Phase != sdpv1alpha1.RolloutPaused {
		t.Fatalf("unhealthy pause must not advance, got %s", d.Phase)
	}
	// Healthy but not yet elapsed: stays Paused.
	recent := metav1.Now()
	ro.Status.PauseStartTime = &recent
	d = Evaluate(ro, 2, 2, 4, true)
	if d.Phase != sdpv1alpha1.RolloutPaused {
		t.Fatalf("unelapsed pause must not advance, got %s", d.Phase)
	}
	// Elapsed + healthy: advances to the next step.
	ro.Status.PauseStartTime = &elapsed
	d = Evaluate(ro, 2, 2, 4, true)
	if d.CurrentStepIndex != 2 {
		t.Fatalf("elapsed pause should advance to step 2, got %d", d.CurrentStepIndex)
	}
	if d.Phase != sdpv1alpha1.RolloutProgressing {
		t.Fatalf("expected Progressing after pause, got %s", d.Phase)
	}
}

// Decision #7 (ui-12 §4.5): without auto-rollback, a canary past the failure
// threshold must stop as a terminal Failed rollout — not wait at the same
// weight forever, and not roll back.
func TestEvaluateHealthFailureWithoutAutoRollbackFails(t *testing.T) {
	ro := mkRollout()
	ro.Spec.AutoRollback = false
	ro.Status.CurrentWeight = 50
	ro.Status.ConsecutiveFailures = 2 // one more pushes past threshold (3)
	d := Evaluate(ro, 2, 2, 4, false)
	if d.Phase != sdpv1alpha1.RolloutFailed {
		t.Fatalf("expected Failed past threshold without auto-rollback, got %s", d.Phase)
	}
	if d.RequeueAfter != 0 {
		t.Fatalf("terminal Failed must not requeue, got %v", d.RequeueAfter)
	}
	if d.CurrentWeight != 50 {
		t.Fatalf("Failed holds the current weight, got %d", d.CurrentWeight)
	}
}

// Below the threshold the rollout keeps progressing regardless of the
// auto-rollback flag — Failed is only reachable once past the threshold.
func TestEvaluateBelowThresholdWithoutAutoRollbackProgresses(t *testing.T) {
	ro := mkRollout()
	ro.Spec.AutoRollback = false
	ro.Status.CurrentWeight = 50
	ro.Status.ConsecutiveFailures = 1
	d := Evaluate(ro, 2, 2, 4, false)
	if d.Phase != sdpv1alpha1.RolloutProgressing {
		t.Fatalf("expected Progressing below threshold, got %s", d.Phase)
	}
}

// A rollout mid-rollback stays pinned at 0% canary — the step walk must not
// scale the failed canary back up or reset the failure count — and ends as
// terminal RolledBack once the canary Deployment has fully scaled down.
func TestRollbackHoldsUntilCanaryScaledDown(t *testing.T) {
	ro := mkRollout()
	ro.Status.Phase = sdpv1alpha1.RolloutRollingBack
	ro.Status.CurrentWeight = 50
	ro.Status.ConsecutiveFailures = 3

	// Canary still terminating (pods available, desired 0): hold at 0%.
	d := Evaluate(ro, 1, 0, 4, false)
	if d.Phase != sdpv1alpha1.RolloutRollingBack {
		t.Fatalf("mid-rollback must hold RollingBack, got %s", d.Phase)
	}
	if d.CurrentWeight != 0 || d.CanaryReplicas != 0 || d.StableReplicas != 4 {
		t.Fatalf("rollback hold must pin 0%% canary / all stable: %+v", d)
	}
	if d.ConsecutiveFailures != 3 {
		t.Fatalf("rollback hold must keep the failure count, got %d", d.ConsecutiveFailures)
	}

	// Canary fully scaled down: terminal RolledBack.
	d = Evaluate(ro, 0, 0, 4, false)
	if d.Phase != sdpv1alpha1.RolloutRolledBack {
		t.Fatalf("scaled-down canary must end RolledBack, got %s", d.Phase)
	}
	if d.CurrentWeight != 0 || d.CanaryReplicas != 0 {
		t.Fatalf("rollback completion must keep 0%% canary: %+v", d)
	}
}

// A positive weight that rounds down to zero pods (5% of 2 replicas) must
// floor at one canary pod — otherwise the health gate waits forever on a
// canary that can never exist. Weight 0 stays at 0 pods.
func TestLowWeightFloorsAtOneCanaryReplica(t *testing.T) {
	w := int32(5)
	ro := mkRollout()
	ro.Spec.Steps = []sdpv1alpha1.CanaryStep{{SetWeight: &w}}

	d := Evaluate(ro, 0, 0, 2, false)
	if d.CurrentWeight != 5 || d.CanaryReplicas != 1 || d.StableReplicas != 1 {
		t.Fatalf("5%% of 2 replicas must floor at 1 canary pod: %+v", d)
	}

	// At the floored weight, a healthy single canary pod advances the walk.
	ro.Status.CurrentWeight = 5
	d = Evaluate(ro, 1, 1, 2, true)
	if d.CurrentStepIndex != 1 {
		t.Fatalf("healthy floored canary must advance, got step %d", d.CurrentStepIndex)
	}

	zero := int32(0)
	ro.Status.CurrentWeight = 0
	ro.Spec.Steps = []sdpv1alpha1.CanaryStep{{SetWeight: &zero}}
	d = Evaluate(ro, 0, 0, 2, false)
	if d.CanaryReplicas != 0 {
		t.Fatalf("weight 0 must keep 0 canary pods, got %d", d.CanaryReplicas)
	}
}
