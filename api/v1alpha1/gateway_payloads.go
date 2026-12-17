package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// StatusUpdatePayload is sent Runner -> Hub over MessageStatusUpdate. It
// carries the live phase of a PipelineRun plus a per-task progress summary,
// so the hub can keep its pipeline_runs / task_runs history rows in sync
// without the runner shipping raw CRD objects over the wire.
type StatusUpdatePayload struct {
	TargetID             string                 `json:"targetID"`
	PipelineRunName      string                 `json:"pipelineRunName"`
	PipelineRunNamespace string                 `json:"pipelineRunNamespace"`
	Phase                PipelineRunPhase       `json:"phase"`
	Message              string                 `json:"message,omitempty"`
	StartTime            *metav1.Time           `json:"startTime,omitempty"`
	CompletionTime       *metav1.Time           `json:"completionTime,omitempty"`
	Tasks                []TaskRunStatusSummary `json:"tasks,omitempty"`
}

// LogChunkPayload is sent Runner -> Hub over MessageLogChunk. Live logs are
// streamed per chunk rather than archived; the hub stores them for display.
type LogChunkPayload struct {
	TargetID        string `json:"targetID"`
	PipelineRunName string `json:"pipelineRunName"`
	TaskName        string `json:"taskName,omitempty"`
	Stream          string `json:"stream,omitempty"` // "stdout" | "stderr"
	Chunk           string `json:"chunk"`
}

// ApplyPipelineRunPayload is the Hub -> Runner envelope carried by
// MessageApplyPipelineRun. Name/Namespace identify the PipelineRun CR the
// Runner must create in its own cluster; they MUST match the Hub's
// pipeline_runs row (CRName / CRNamespace) so the status updates the Runner
// streams back route to the correct run on the Hub side. Spec is the fully
// resolved DAG to execute.
type ApplyPipelineRunPayload struct {
	Name      string          `json:"name"`
	Namespace string          `json:"namespace"`
	Spec      PipelineRunSpec `json:"spec"`
	// RunID is the hub-side pipeline_runs row ID (UUID). Carried through
	// PipelineRun/TaskRun CRs into the job env (SDP_RUN_ID) so task scripts
	// can stream artifacts to PUT /api/v1/runs/{runId}/artifacts/{name}.
	RunID string `json:"runID,omitempty"`
	// RunToken is the per-run short-lived bearer token (SDP_RUN_TOKEN,
	// runner-auth.md §3): minted hub-side at dispatch, delivered over this
	// already-authenticated frame, injected into Job pods as an env var.
	// The hub's artifact signing endpoints authorize it against the run's
	// declared key set; a terminal run kills it regardless of exp.
	RunToken string `json:"runToken,omitempty"`
	// PublishVersion is the hub-side pipeline/publish version this run was
	// triggered from. It's an optional, immutable marker captured by the
	// ApplyHandler as a snapshot annotation so the exact stage/task
	// definitions that produced this run are reconstructable later
	// (see C-03 — "trigger-time snapshot 固化").
	PublishVersion string `json:"publishVersion,omitempty"`
	// ResumeFrom lists tasks already Succeeded in earlier segments. The exec
	// segment coordinator seeds them as done and skips their execution.
	ResumeFrom []string `json:"resumeFrom,omitempty"`
}

// RolloutAction is the operator command carried by RolloutControlPayload.
type RolloutAction string

const (
	RolloutActionPause    RolloutAction = "pause"    // hold the rollout at the current weight
	RolloutActionPromote  RolloutAction = "promote"  // resume / advance past the current step
	RolloutActionRollback RolloutAction = "rollback" // revert to 0% canary weight and abort
)

// RolloutControlPayload is the Hub -> Runner envelope carried by
// MessageRolloutControl. It relays an operator's progressive-delivery
// command for a Release-type task's Rollout CR, identified by the owning
// PipelineRun CR name and the task name. The dispatch handler patches the
// matching Rollout with a control annotation; the RolloutReconciler observes
// it, applies the command to Status (scale/step changes), and clears the
// annotation — keeping all Rollout writes inside the reconciler.
type RolloutControlPayload struct {
	PipelineRunName string        `json:"pipelineRunName"`
	TaskName        string        `json:"taskName"`
	Action          RolloutAction `json:"action"`
	// Operator is the hub-resolved identity of who issued the command;
	// recorded in the Rollout's status message for audit.
	Operator string `json:"operator,omitempty"`
}

// ApproveTaskPayload is the Hub -> Runner envelope carried by
// MessageApproveTask. It relays an approver's decision for a paused
// Approval-type task, identified by the owning PipelineRun CR name and the
// task name. The Runner patches the corresponding TaskRun.Approval status,
// which the PipelineRun controller observes to advance (or fail) the DAG.
type ApproveTaskPayload struct {
	PipelineRunName string `json:"pipelineRunName"`
	TaskName        string `json:"taskName"`
	// Approver is the hub-resolved identity (email/user id) of the person
	// who made this decision; recorded in TaskRun.Status.Approval.ApprovedBy.
	Approver string `json:"approver"`
	// Rejected, when true, fails the PipelineRun immediately.
	Rejected bool `json:"rejected,omitempty"`
}

// RerunTaskPayload is the Hub -> Runner envelope carried by
// MessageRerunTask. It asks the Runner to reset a single task (and,
// transitively, every downstream task that depends on it) so the DAG picks
// it up again — without re-dispatching the entire PipelineRun. The Runner's
// RerunHandler finds the TaskRun by the pipeline-run/task labels, clears its
// terminal state, and deletes the underlying Job/Rollout so it is rebuilt.
type RerunTaskPayload struct {
	PipelineRunName string `json:"pipelineRunName"`
	TaskName        string `json:"taskName"`
	// Operator is the hub-resolved identity issuing the rerun (audit only).
	Operator string `json:"operator,omitempty"`
	// RunToken is a freshly minted per-run token for this rerun generation
	// (D6). The hub mints it at rerun acceptance; the runner writes it back
	// to pr.Spec.HubRunToken so rebuilt TaskRuns inherit the new identity
	// instead of the first generation's dead/expiring token. No old-token
	// fallback: the hub fails a rerun whose token cannot be minted, and the
	// runner stamps whatever it is given (an empty token clears the spec).
	RunToken string `json:"runToken,omitempty"`
}

// CancelPipelineRunPayload is the Hub -> Runner envelope carried by
// MessageCancelPipelineRun. It asks the Runner to stop the named PipelineRun.
//
// The Runner's dispatch handler does NOT write status itself — it stamps the
// AnnCancelRequested annotation and lets the PipelineRun reconciler apply the
// cancel, so the reconciler stays the only writer of PipelineRun status
// (writing it from the handler would race the reconcile loop).
type CancelPipelineRunPayload struct {
	PipelineRunName string `json:"pipelineRunName"`
	// Namespace is the cluster namespace holding the PipelineRun CR. The Hub
	// knows it from its pipeline_runs row (CRNamespace), so the Runner needs
	// no cluster-wide lookup to resolve the CR.
	Namespace string `json:"namespace"`
	// Operator is the hub-resolved identity issuing the cancel (audit only).
	Operator string `json:"operator,omitempty"`
}

// Cancel-request annotations: stamped by the Runner's dispatch.CancelHandler,
// consumed and cleared by PipelineRunReconciler. They live here beside the
// payload so both sides agree on exactly one pair of keys.
const (
	// AnnCancelRequested marks that an operator asked to cancel the run; its
	// presence (value "true") is what the reconciler keys on.
	AnnCancelRequested = "sdp.io/cancel-requested"
	// AnnCancelOperator records who asked, for the status message / audit.
	AnnCancelOperator = "sdp.io/cancel-operator"
)

// ApprovalDecisionRecord is one entry of the approval intent carried on a
// TaskRun annotation. The handler appends to the list; the TaskRun
// reconciler consumes it into Status.Approval.
type ApprovalDecisionRecord struct {
	Approver string `json:"approver"`
	Rejected bool   `json:"rejected,omitempty"`
}

// Command-intent annotations. Dispatch handlers only stamp these; the
// reconcilers consume them and are the sole writers of Status.
const (
	// AnnApprovalDecision holds a JSON list of ApprovalDecisionRecord.
	AnnApprovalDecision = "sdp.io/approval-decision"
	// AnnRerunRequested marks a rerun command on a TaskRun and on its owning
	// PipelineRun (the latter revives a Failed run so the DAG can reschedule).
	AnnRerunRequested = "sdp.io/rerun-requested"
	AnnRerunOperator  = "sdp.io/rerun-operator"
)

// Agent op lifecycle states reported via MessageAgentOpStatus. They mirror
// the hub-side agent_ops ledger (hub internal/target/models): the Runner may
// move an op forward queued→running→succeeded|failed; terminal states are
// immutable and rejected by the hub's transition guard.
const (
	AgentOpStatusRunning   = "running"
	AgentOpStatusSucceeded = "succeeded"
	AgentOpStatusFailed    = "failed"
	AgentOpStreamStdout    = "stdout"
	AgentOpStreamStderr    = "stderr"

	// AgentOpTypeExec is the primary op dispatched to the Runner (§16.5):
	// run a command/script in the target cluster as a Job.
	AgentOpTypeExec = "exec"
	// AgentOpTypeUpgrade self-upgrades the Runner binary itself
	// (INSTALL-UPGRADE-EXECUTOR-DESIGN): Detail carries the target version;
	// the runner replaces its own Deployment image via a kubectl Job and the
	// hub settles the op from the upgraded runner's agent_info frame.
	AgentOpTypeUpgrade = "upgrade"
)

// AgentOpDispatchPayload is the Hub -> Runner envelope carried by
// MessageAgentOp. OpID identifies the hub-side agent_ops ledger row the
// Runner's status/log reports must reference. Detail carries the op argument
// verbatim (the command or script for exec). Kubeconfig is set only for
// kubeconfig-access environments: the Runner is the direct-connect executor
// and legitimately needs cluster access the hub itself does not have; the
// wire is the authenticated gateway connection (§9.5 trust boundary).
type AgentOpDispatchPayload struct {
	OpID       string `json:"opID"`
	TargetID   string `json:"targetID"`
	EnvID      string `json:"envID,omitempty"`
	OpType     string `json:"opType"` // exec | upgrade (self-upgrade runs as a kubectl Job)
	Detail     string `json:"detail"`
	Namespace  string `json:"namespace,omitempty"` // where the op's Job runs; hub supplies the environment namespace
	Kubeconfig []byte `json:"kubeconfig,omitempty"`
}

// AgentOpStatusPayload is the Runner -> Hub envelope carried by
// MessageAgentOpStatus: one lifecycle transition of a dispatched op.
type AgentOpStatusPayload struct {
	OpID    string `json:"opID"`
	Status  string `json:"status"` // running | succeeded | failed
	Message string `json:"message,omitempty"`
}

// AgentInfoPayload is the Runner -> Hub envelope carried by
// MessageAgentInfo (RUNNER-REFLUX-SPEC §5): a one-shot self-identification
// frame sent immediately after every successful (re)connect. The hub uses it
// to persist targets.agent_version / last_seen_at (unlocking version
// compatibility checks) and to reconcile a pending upgrade op: when the
// freshly reconnected runner reports the version an upgrade was targeting,
// the upgrade ledger row reaches its succeeded terminal state.
//
// TargetName is advisory only — the hub's connection-level identity (resolved
// from X-Target-Name at dial time) is authoritative; a mismatch is audited
// and the frame ignored, never trusted.
type AgentInfoPayload struct {
	AgentVersion string   `json:"agentVersion"`
	OS           string   `json:"os"`
	Arch         string   `json:"arch"`
	Capabilities []string `json:"capabilities,omitempty"`
	TargetName   string   `json:"targetName,omitempty"`
	GoVersion    string   `json:"goVersion,omitempty"`
}

// AgentOpLogPayload is the Runner -> Hub envelope carried by
// MessageAgentOpLog: one streamed output chunk of a running op.
type AgentOpLogPayload struct {
	OpID   string `json:"opID"`
	Stream string `json:"stream,omitempty"` // stdout | stderr
	Chunk  string `json:"chunk"`
}

// CredentialRotatePayload is the Hub -> Runner envelope carried by
// MessageCredentialRotate. Credential is the plaintext replacement for the
// runner's per-target gateway credential — same trust model as
// ApplyPipelineRunPayload.RunToken: the frame rides a TLS-authenticated WS
// session, and the hub has already swapped the value into the targets row
// (previous value parked in credential_prev as the grace column).
type CredentialRotatePayload struct {
	Credential string `json:"credential"`
	// Fingerprint is the sha256 hex prefix (16 chars) of Credential. The
	// Runner echoes it back in CredentialAckPayload; the hub clears the
	// grace column only when the echo matches the value it sent last.
	Fingerprint string `json:"fingerprint"`
}

// CredentialAckPayload is the Runner -> Hub envelope carried by
// MessageCredentialAck: confirmation that the newest rotated credential was
// persisted to the runner's credential file. Fingerprint must match the
// hub's last-sent rotation for that target; a mismatched ack is ignored.
type CredentialAckPayload struct {
	Fingerprint string `json:"fingerprint"`
}
