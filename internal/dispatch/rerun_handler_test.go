package dispatch

import (
	"context"
	"encoding/json"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

func mkTask(name, stage, mode string, deps ...string) sdpv1alpha1.PipelineTaskSpec {
	return sdpv1alpha1.PipelineTaskSpec{
		Name:          name,
		Type:          sdpv1alpha1.TaskTypeBuild,
		Stage:         stage,
		ExecutionMode: sdpv1alpha1.ExecutionMode(mode),
		DependsOn:     deps,
	}
}

func TestDownstreamTasksLinear(t *testing.T) {
	tasks := []sdpv1alpha1.PipelineTaskSpec{
		mkTask("a", "s", "Parallel"),
		mkTask("b", "s", "Parallel", "a"),
		mkTask("c", "s", "Parallel", "b"),
	}
	got := DependentsOf(tasks, "a")
	want := map[string]bool{"b": true, "c": true}
	if len(got) != 2 {
		t.Fatalf("expected 2 downstream, got %v", got)
	}
	for _, g := range got {
		if !want[g] {
			t.Fatalf("unexpected downstream %q", g)
		}
	}
	if len(DependentsOf(tasks, "c")) != 0 {
		t.Fatal("leaf has no downstream")
	}
}

func TestDownstreamTasksDiamond(t *testing.T) {
	tasks := []sdpv1alpha1.PipelineTaskSpec{
		mkTask("a", "s", "Parallel"),
		mkTask("b", "s", "Parallel", "a"),
		mkTask("c", "s", "Parallel", "a"),
		mkTask("d", "s", "Parallel", "b", "c"),
	}
	got := DependentsOf(tasks, "a")
	if len(got) != 3 {
		t.Fatalf("expected 3 downstream in diamond, got %v", got)
	}
}

func newRerunClient(objs ...client.Object) *RerunHandler {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = sdpv1alpha1.AddToScheme(scheme)
	b := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&sdpv1alpha1.TaskRun{}, &sdpv1alpha1.PipelineRun{})
	if len(objs) > 0 {
		b = b.WithObjects(objs...)
	}
	return &RerunHandler{Client: b.Build()}
}

// The handler stamps intents and deletes downstream TaskRuns. It never writes
// the target's (or run's) Status — that is the reconcilers' job.
func TestRerunHandlerStampsIntentsAndDeletesDownstream(t *testing.T) {
	ctx := context.Background()
	pr := &sdpv1alpha1.PipelineRun{
		ObjectMeta: metav1.ObjectMeta{Name: "pr1", Namespace: "ns"},
		Spec: sdpv1alpha1.PipelineRunSpec{
			Tasks: []sdpv1alpha1.PipelineTaskSpec{
				mkTask("a", "s", "Parallel"),
				mkTask("b", "s", "Parallel", "a"),
			},
		},
	}
	trA := &sdpv1alpha1.TaskRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pr1-a", Namespace: "ns",
			Labels: map[string]string{"sdp.io/pipeline-run": "pr1", "sdp.io/task": "a"},
		},
		Spec:   sdpv1alpha1.TaskRunSpec{PipelineRunRef: "pr1", TaskName: "a", Namespace: "ns", Type: sdpv1alpha1.TaskTypeBuild},
		Status: sdpv1alpha1.TaskRunStatus{Phase: sdpv1alpha1.TaskRunFailed, JobRef: "job-a", RetryCount: 2},
	}
	trB := &sdpv1alpha1.TaskRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pr1-b", Namespace: "ns",
			Labels: map[string]string{"sdp.io/pipeline-run": "pr1", "sdp.io/task": "b"},
		},
		Spec:   sdpv1alpha1.TaskRunSpec{PipelineRunRef: "pr1", TaskName: "b", Namespace: "ns", Type: sdpv1alpha1.TaskTypeBuild},
		Status: sdpv1alpha1.TaskRunStatus{Phase: sdpv1alpha1.TaskRunPending, JobRef: "job-b"},
	}

	h := newRerunClient(pr, trA, trB)
	payload, _ := json.Marshal(sdpv1alpha1.RerunTaskPayload{PipelineRunName: "pr1", TaskName: "a", Operator: "alice"})
	if err := h.Handle(payload); err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}

	// The target TaskRun must be deleted (delete+recreate rerun), not patched
	// with a two-phase intent that can be lost on a Status-update conflict.
	var gotA sdpv1alpha1.TaskRun
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "pr1-a"}, &gotA); !apierrors.IsNotFound(err) {
		t.Fatalf("target TaskRun should be deleted, got err=%v", err)
	}

	var gotB sdpv1alpha1.TaskRun
	err := h.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "pr1-b"}, &gotB)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("downstream TaskRun should be deleted, got err=%v phase=%s", err, gotB.Status.Phase)
	}

	var gotPR sdpv1alpha1.PipelineRun
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "pr1"}, &gotPR); err != nil {
		t.Fatalf("get pr: %v", err)
	}
	if gotPR.Annotations[sdpv1alpha1.AnnRerunRequested] != "true" {
		t.Error("PipelineRun must carry the revive intent")
	}
}

func TestRerunHandlerStampsReviveIntentOnFailedRun(t *testing.T) {
	ctx := context.Background()
	pr := &sdpv1alpha1.PipelineRun{
		ObjectMeta: metav1.ObjectMeta{Name: "pr9", Namespace: "ns"},
		Spec:       sdpv1alpha1.PipelineRunSpec{Tasks: []sdpv1alpha1.PipelineTaskSpec{mkTask("a", "s", "Parallel")}},
		Status:     sdpv1alpha1.PipelineRunStatus{Phase: sdpv1alpha1.PipelineRunFailed},
	}
	trA := &sdpv1alpha1.TaskRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pr9-a", Namespace: "ns",
			Labels: map[string]string{"sdp.io/pipeline-run": "pr9", "sdp.io/task": "a"},
		},
		Spec:   sdpv1alpha1.TaskRunSpec{PipelineRunRef: "pr9", TaskName: "a", Namespace: "ns", Type: sdpv1alpha1.TaskTypeBuild},
		Status: sdpv1alpha1.TaskRunStatus{Phase: sdpv1alpha1.TaskRunFailed, JobRef: "job-a"},
	}
	h := newRerunClient(pr, trA)
	payload, _ := json.Marshal(sdpv1alpha1.RerunTaskPayload{PipelineRunName: "pr9", TaskName: "a", Operator: "bob"})
	if err := h.Handle(payload); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	var got sdpv1alpha1.PipelineRun
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "pr9"}, &got); err != nil {
		t.Fatalf("get pr: %v", err)
	}
	if got.Status.Phase != sdpv1alpha1.PipelineRunFailed {
		t.Errorf("handler must not revive status, got %s", got.Status.Phase)
	}
	if got.Annotations[sdpv1alpha1.AnnRerunOperator] != "bob" {
		t.Errorf("operator intent = %q, want bob", got.Annotations[sdpv1alpha1.AnnRerunOperator])
	}
}

func TestRerunHandlerKeepsCancelledRunStatus(t *testing.T) {
	pr := &sdpv1alpha1.PipelineRun{
		ObjectMeta: metav1.ObjectMeta{Name: "prc", Namespace: "ns"},
		Spec:       sdpv1alpha1.PipelineRunSpec{Tasks: []sdpv1alpha1.PipelineTaskSpec{mkTask("a", "s", "Parallel")}},
		Status:     sdpv1alpha1.PipelineRunStatus{Phase: sdpv1alpha1.PipelineRunCancelled},
	}
	trA := &sdpv1alpha1.TaskRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "prc-a", Namespace: "ns",
			Labels: map[string]string{"sdp.io/pipeline-run": "prc", "sdp.io/task": "a"},
		},
		Spec:   sdpv1alpha1.TaskRunSpec{PipelineRunRef: "prc", TaskName: "a", Namespace: "ns", Type: sdpv1alpha1.TaskTypeBuild},
		Status: sdpv1alpha1.TaskRunStatus{Phase: sdpv1alpha1.TaskRunFailed, JobRef: "job-a"},
	}
	h := newRerunClient(pr, trA)
	payload, _ := json.Marshal(sdpv1alpha1.RerunTaskPayload{PipelineRunName: "prc", TaskName: "a"})
	if err := h.Handle(payload); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	var got sdpv1alpha1.PipelineRun
	if err := h.Client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "prc"}, &got); err != nil {
		t.Fatalf("get pr: %v", err)
	}
	if got.Status.Phase != sdpv1alpha1.PipelineRunCancelled {
		t.Errorf("run phase = %s, want Cancelled (must not be revived by the handler)", got.Status.Phase)
	}
}

// D6: a fresh per-run token in the rerun payload must be stamped onto the
// PipelineRun spec so rebuilt TaskRuns inherit it instead of the first
// generation's dead token. Token goes to the Spec field only, never an
// annotation (annotations are watchable/logged surfaces).
func TestRerunHandlerStampsFreshRunTokenOnSpec(t *testing.T) {
	ctx := context.Background()
	pr := &sdpv1alpha1.PipelineRun{
		ObjectMeta: metav1.ObjectMeta{Name: "tok1", Namespace: "ns"},
		Spec: sdpv1alpha1.PipelineRunSpec{
			Tasks:       []sdpv1alpha1.PipelineTaskSpec{mkTask("a", "s", "Parallel")},
			HubRunToken: "sdp_run_OLD",
		},
	}
	trA := &sdpv1alpha1.TaskRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "tok1-a", Namespace: "ns",
			Labels: map[string]string{"sdp.io/pipeline-run": "tok1", "sdp.io/task": "a"},
		},
		Spec:   sdpv1alpha1.TaskRunSpec{PipelineRunRef: "tok1", TaskName: "a", Namespace: "ns", Type: sdpv1alpha1.TaskTypeBuild},
		Status: sdpv1alpha1.TaskRunStatus{Phase: sdpv1alpha1.TaskRunFailed},
	}
	h := newRerunClient(pr, trA)
	payload, _ := json.Marshal(sdpv1alpha1.RerunTaskPayload{
		PipelineRunName: "tok1", TaskName: "a", Operator: "alice", RunToken: "sdp_run_NEW",
	})
	if err := h.Handle(payload); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	var got sdpv1alpha1.PipelineRun
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "tok1"}, &got); err != nil {
		t.Fatalf("get pr: %v", err)
	}
	if got.Spec.HubRunToken != "sdp_run_NEW" {
		t.Errorf("Spec.HubRunToken = %q, want sdp_run_NEW", got.Spec.HubRunToken)
	}
	for k, v := range got.Annotations {
		if v == "sdp_run_NEW" {
			t.Errorf("token leaked into annotation %q (never store token in annotations)", k)
		}
	}
}

// No legacy fallback: an empty payload token must NOT be allowed to silently
// reuse the old (dead/expiring) spec token. The hub is now responsible for
// failing a rerun whose token cannot be minted; the runner simply stamps
// whatever it is given, so an empty token clears the spec rather than
// inheriting the previous generation's identity.
func TestRerunHandlerDoesNotInheritOldTokenWhenPayloadEmpty(t *testing.T) {
	ctx := context.Background()
	pr := &sdpv1alpha1.PipelineRun{
		ObjectMeta: metav1.ObjectMeta{Name: "tok2", Namespace: "ns"},
		Spec: sdpv1alpha1.PipelineRunSpec{
			Tasks:       []sdpv1alpha1.PipelineTaskSpec{mkTask("a", "s", "Parallel")},
			HubRunToken: "sdp_run_OLD",
		},
	}
	trA := &sdpv1alpha1.TaskRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "tok2-a", Namespace: "ns",
			Labels: map[string]string{"sdp.io/pipeline-run": "tok2", "sdp.io/task": "a"},
		},
		Spec:   sdpv1alpha1.TaskRunSpec{PipelineRunRef: "tok2", TaskName: "a", Namespace: "ns", Type: sdpv1alpha1.TaskTypeBuild},
		Status: sdpv1alpha1.TaskRunStatus{Phase: sdpv1alpha1.TaskRunFailed},
	}
	h := newRerunClient(pr, trA)
	payload, _ := json.Marshal(sdpv1alpha1.RerunTaskPayload{PipelineRunName: "tok2", TaskName: "a"})
	if err := h.Handle(payload); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	var got sdpv1alpha1.PipelineRun
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "tok2"}, &got); err != nil {
		t.Fatalf("get pr: %v", err)
	}
	if got.Spec.HubRunToken != "" {
		t.Errorf("Spec.HubRunToken = %q, want empty (no old-token inheritance)", got.Spec.HubRunToken)
	}
}
