package metrics

import (
	"strings"
	"testing"

	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The controller-runtime metrics server serves its own registry; the B-09
// collectors must appear there (not only on the client_golang default
// registry, which the manager never exposes).
func TestRegisterExposesCollectorsOnControllerRuntimeRegistry(t *testing.T) {
	Register()
	// CounterVec families with zero children are omitted from Gather output;
	// activate one child per vec so the family appears.
	RecordTaskRunPhase("deploy", "succeeded")
	Alert("pipelinerun", "pr-test", "test detail")
	mfs, err := crmetrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather from controller-runtime registry: %v", err)
	}
	found := map[string]bool{}
	for _, mf := range mfs {
		if strings.HasPrefix(mf.GetName(), "sdp_runner_") {
			found[mf.GetName()] = true
		}
	}
	for _, name := range []string{
		"sdp_runner_taskrun_phase_transitions_total",
		"sdp_runner_rollout_current_canary_weight",
		"sdp_runner_connector_reconnects_total",
		"sdp_runner_alert_failures_total",
	} {
		if !found[name] {
			t.Errorf("%s missing from controller-runtime registry", name)
		}
	}
	if !Registered() {
		t.Error("Registered() = false after Register()")
	}
}
