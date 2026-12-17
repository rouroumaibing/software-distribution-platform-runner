package execmode

// run.go is the Job entrypoint: dispatch by SDP_ENV_TYPE, guarantee a
// terminal report even on failure, and map the outcome to the process exit
// code (0 = succeeded; the hub's BackoffLimit=0 Job plus its own retry
// budget own rescheduling — RUNNER-INHUB §3.4 step 5).

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// envKind discriminates the execution branch the hub chose at launch.
const (
	envKindKubernetes = "kubernetes"
	envKindVM         = "vm"
)

// Run executes the dispatch payload and returns the process exit code.
func Run() int {
	base := os.Getenv("SDP_CALLBACK_BASE")
	token := os.Getenv("SDP_RUN_TOKEN")
	runID := os.Getenv("SDP_RUN_ID")
	dispatchJobID := os.Getenv("SDP_DISPATCH_JOB_ID")
	kind := os.Getenv("SDP_ENV_TYPE")
	if base == "" || token == "" || runID == "" {
		log.Printf("execmode: missing SDP_CALLBACK_BASE / SDP_RUN_TOKEN / SDP_RUN_ID — cannot report or authenticate")
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	dir := envOr("SDP_EXEC_CONN_DIR", ConnDir)
	m, err := loadConn(dir)
	if err != nil {
		log.Printf("%v", err)
		return 2
	}
	cb, err := NewCallbackClient(base, runID, token, m.CAPEM)
	if err != nil {
		log.Printf("%v", err)
		return 2
	}

	started := time.Now()
	log.Printf("execmode: run %s (%s) starting, payload name=%q tasks=%d",
		runID, kind, m.Payload.Name, len(m.Payload.Spec.Tasks))

	var execErr error
	var paused bool
	switch kind {
	case envKindKubernetes:
		paused, execErr = runKubernetes(ctx, m, cb)
	case envKindVM:
		paused, execErr = newVMExec(m, cb).run(ctx)
	default:
		execErr = fmt.Errorf("execmode: unknown SDP_ENV_TYPE %q (want %s|%s)", kind, envKindKubernetes, envKindVM)
	}

	phase := sdpv1alpha1.PipelineRunSucceeded
	msg := fmt.Sprintf("exec container finished in %s", time.Since(started).Round(time.Second))
	if paused {
		phase = sdpv1alpha1.PipelineRunRunning
		msg = "segment paused at approval gate"
	}
	if execErr != nil {
		phase = sdpv1alpha1.PipelineRunFailed
		msg = execErr.Error()
		log.Printf("execmode: run %s failed: %v", runID, execErr)
	} else {
		log.Printf("execmode: run %s succeeded in %s", runID, time.Since(started).Round(time.Second))
	}
	// Terminal report is unconditional: even on error the hub must absorb a
	// final state (its CAS keeps Failed absorbing; reap/timeout owns resched).
	term := &sdpv1alpha1.StatusUpdatePayload{
		TargetID:             runID, // hub overwrites identity from the token's run
		PipelineRunName:      m.Payload.Name,
		PipelineRunNamespace: m.Payload.Namespace,
		Phase:                phase,
		Message:              msg,
	}
	if err := cb.Send(sdpv1alpha1.MessageStatusUpdate, term); err != nil {
		log.Printf("execmode: terminal report failed: %v", err)
		if execErr == nil {
			// A successful run whose terminal frame never landed would leave
			// the hub waiting until reap/timeout — fail the Job so the hub
			// reschedules rather than guessing.
			return 1
		}
	}
	// Segment-done is the hub's cue to retire this dispatch row and re-enter
	// the orchestrator. It is distinct from run terminal: a paused segment
	// reports Running above and exits 0 with no downstream work started.
	if dispatchJobID != "" {
		if err := cb.SendSegment(SegmentDoneFrame{DispatchJobID: dispatchJobID, Paused: paused, Reason: msg}); err != nil {
			log.Printf("execmode: segment-done report failed: %v", err)
			return 1
		}
	} else {
		log.Printf("execmode: SDP_DISPATCH_JOB_ID missing — hub orchestrator will not advance this segment")
	}
	if execErr != nil {
		return 1
	}
	return 0
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
