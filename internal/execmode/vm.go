package execmode

import (
	"context"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// vmExec runs a pipeline DAG against a vm target: per task it generates a
// temporary shell script, executes it over ssh, and the script's exit code is
// the verdict — 0 = succeeded (including a normal shell exit), anything else
// = failed (RUNNER-INHUB §3.4 step 3, vm 分支). stdout/stderr stream back as
// log chunks through the callback transport.
type vmExec struct {
	material *connMaterial
	cb       *CallbackClient
	runner   SSHRunner
	workRoot string // remote working directory root for this run
	summary  *runSummary
	mu       sync.Mutex
	scripts  map[string]string // task -> script sent over ssh (diagnostics/tests)
}

// SSHRunner executes one script on one host. The real implementation wraps
// golang.org/x/crypto/ssh; tests inject a fake. It must honor ctx
// cancellation (kill the session) so SIGTERM shutdown stays bounded.
type SSHRunner interface {
	Run(ctx context.Context, host SSHHost, auth *sshAuth, script string, stdout, stderr io.Writer) (int, error)
}

// sshAuth carries the resolved credential (exactly one of key/password is
// set — the hub guarantees one of both exists, conn.go).
type sshAuth struct {
	KeyPEM   []byte
	Password string
}

func (m *connMaterial) auth() *sshAuth {
	return &sshAuth{KeyPEM: m.SSHKeyPEM, Password: m.SSHPassword}
}

func newVMExec(m *connMaterial, cb *CallbackClient) *vmExec {
	return &vmExec{
		material: m,
		cb:       cb,
		runner:   &cryptoSSHRunner{},
		workRoot: fmt.Sprintf("/tmp/sdp-exec-%s", m.Payload.RunID),
		summary:  newTaskSummary(m.Payload.Spec.Tasks, m.Payload.ResumeFrom...),
		scripts:  map[string]string{},
	}
}

// run executes the segment and reports progress. paused=true means the segment
// stopped at an approval gate: no terminal Succeeded frame is sent, because
// the hub owns the gate and will enqueue the resume segment after a decision.
func (v *vmExec) run(ctx context.Context) (bool, error) {
	p := v.material.Payload
	summary := v.summary
	paused := false

	// Topological walk of the already-resolved DAG (spec.tasks is complete
	// per RUNNER-INHUB §3.5 — execution never reorders, it only obeys
	// dependsOn). Siblings run in parallel unless ExecutionModeSerial.
	for {
		batch, gatePaused, err := nextReady(p.Spec.Tasks, summary)
		if err != nil {
			// Unreachable upstream: mark remaining tasks failed.
			for _, t := range p.Spec.Tasks {
				summary.failIfPending(t.Name, "upstream dependency failed")
			}
			break
		}
		if len(batch) == 0 {
			paused = gatePaused
			break
		}
		serial := len(batch) > 1 && batch[0].ExecutionMode == sdpv1alpha1.ExecutionModeSerial
		var wg sync.WaitGroup
		for _, task := range batch {
			if summary.failedUpstream(task.DependsOn) {
				summary.failIfPending(task.Name, "upstream dependency failed")
				continue
			}
			if serial {
				v.execTask(ctx, task)
				continue
			}
			wg.Add(1)
			go func(task sdpv1alpha1.PipelineTaskSpec) {
				defer wg.Done()
				v.execTask(ctx, task)
			}(task)
		}
		if !serial {
			wg.Wait()
		}
	}

	phase := sdpv1alpha1.PipelineRunSucceeded
	msg := "run complete"
	if v.summary.failedAny() {
		phase = sdpv1alpha1.PipelineRunFailed
		msg = "segment failed"
	} else if paused {
		phase = sdpv1alpha1.PipelineRunRunning
		msg = "paused at approval gate"
	}
	return paused, v.cb.Send(sdpv1alpha1.MessageStatusUpdate, v.summary.statusFrame(p, phase, msg))
}

// execTask runs one task's script over ssh and records the verdict. A
// non-zero exit (or execution error) marks the task failed — the exit code
// travels in the message so the hub's lastError carries it (design §6 gate 2).
func (v *vmExec) execTask(ctx context.Context, task sdpv1alpha1.PipelineTaskSpec) {
	host := v.material.SSHHosts[0]
	summary := v.summary
	script, err := v.buildScript(task)
	if err != nil {
		summary.failIfPending(task.Name, err.Error())
		v.report(summary.statusFrame(v.material.Payload, v.phaseFor(summary), summary.messageFor(task.Name)))
		return
	}
	v.mu.Lock()
	v.scripts[task.Name] = script
	v.mu.Unlock()
	log.Printf("execmode: vm task %q -> %s@%s", task.Name, host.User, host.Host)

	outR, outW := io.Pipe()
	errR, errW := io.Pipe()
	var wg sync.WaitGroup
	wg.Add(2)
	go streamToChunks(&wg, outR, "stdout", task.Name, v.material, v.cb)
	go streamToChunks(&wg, errR, "stderr", task.Name, v.material, v.cb)

	code, err := v.runner.Run(ctx, host, v.material.auth(), script, outW, errW)
	_ = outW.Close()
	_ = errW.Close()
	wg.Wait()

	switch {
	case ctx.Err() != nil:
		summary.failIfPending(task.Name, "cancelled before completion")
	case err != nil:
		summary.failIfPending(task.Name, fmt.Sprintf("ssh execution failed: %v", err))
	case code != 0:
		summary.failIfPending(task.Name, fmt.Sprintf("script exited with code %d", code))
	default:
		summary.succeed(task.Name)
	}
	// Per-task frame so the hub's task_runs trail the DAG live.
	v.report(summary.statusFrame(v.material.Payload, v.phaseFor(summary), summary.messageFor(task.Name)))
}

// buildScript renders the temporary script for one task. vm tasks are
// command/script based: ScriptPath implies a repo checkout (git clone into
// the task workdir first); Command/Args run directly. Approval gates are
// hub-owned and have no vm form — failing explicitly if one ever reaches the
// script builder (nextReady normally pauses the segment before this point).
func (v *vmExec) buildScript(task sdpv1alpha1.PipelineTaskSpec) (string, error) {
	if task.Type == sdpv1alpha1.TaskTypeApproval {
		return "", fmt.Errorf("approval tasks have no vm execution form (hub-owned gate); pipeline %q uses an Approval stage on a vm target",
			v.material.Payload.Name)
	}
	var sb strings.Builder
	// Every task gets its own working directory: parallel siblings never
	// trample each other's checkouts, and Command-only tasks still run from
	// a stable cwd (the mkdir line doubles as the script's task identity).
	dir := fmt.Sprintf("%s/%s", v.workRoot, task.Name)
	fmt.Fprintf(&sb, "set -eu\nmkdir -p %q\ncd %q\n", v.workRoot, dir)
	if task.Repo != nil || v.material.Payload.Spec.Repo != nil {
		repo := task.Repo
		if repo == nil {
			repo = v.material.Payload.Spec.Repo
		}
		clone := fmt.Sprintf("git clone --depth 1 %q %q", repo.URL, dir)
		if repo.Ref != "" {
			clone += fmt.Sprintf(" && git -C %q fetch --depth 1 origin %q && git -C %q checkout FETCH_HEAD", dir, repo.Ref, dir)
		}
		sb.WriteString(clone + "\n")
		if task.ScriptPath != "" {
			fmt.Fprintf(&sb, "cd %q && sh %q", dir, task.ScriptPath)
			for _, a := range task.ScriptArgs {
				sb.WriteString(" " + shellQuote(a))
			}
			sb.WriteString("\n")
			return sb.String(), nil
		}
	}
	if task.ScriptPath != "" && task.Repo == nil && v.material.Payload.Spec.Repo == nil {
		return "", fmt.Errorf("task %q sets scriptPath %q but the run has no repo source to check out", task.Name, task.ScriptPath)
	}
	if len(task.Command) > 0 {
		parts := make([]string, 0, len(task.Command)+len(task.Args))
		for _, c := range append(append([]string{}, task.Command...), task.Args...) {
			parts = append(parts, shellQuote(c))
		}
		sb.WriteString(strings.Join(parts, " ") + "\n")
		return sb.String(), nil
	}
	return "", fmt.Errorf("task %q carries neither command nor scriptPath — nothing to execute on the vm target", task.Name)
}

func (v *vmExec) report(frame *sdpv1alpha1.StatusUpdatePayload) {
	if err := v.cb.Send(sdpv1alpha1.MessageStatusUpdate, frame); err != nil {
		log.Printf("execmode: vm report failed (continuing): %v", err)
	}
}

func (v *vmExec) phaseFor(summary *runSummary) sdpv1alpha1.PipelineRunPhase {
	if summary.failedAny() {
		return sdpv1alpha1.PipelineRunFailed
	}
	return sdpv1alpha1.PipelineRunRunning
}

// streamToChunks splits one output stream into log chunk frames (same soft
// 8KB cap as pkg/logstream) and ships them through the callback transport.
func streamToChunks(wg *sync.WaitGroup, r io.Reader, stream, task string, m *connMaterial, cb *CallbackClient) {
	defer wg.Done()
	buf := make([]byte, 8*1024)
	var carry []byte
	for {
		n, err := r.Read(buf)
		if n > 0 {
			carry = append(carry, buf[:n]...)
			for len(carry) >= 8*1024 {
				cb.SendLogChunk(chunkFrame(m, task, stream, carry[:8*1024]))
				carry = carry[8*1024:]
			}
		}
		if err != nil {
			if len(carry) > 0 {
				cb.SendLogChunk(chunkFrame(m, task, stream, carry))
			}
			return
		}
	}
}

func chunkFrame(m *connMaterial, task, stream string, b []byte) sdpv1alpha1.LogChunkPayload {
	return sdpv1alpha1.LogChunkPayload{
		TargetID:        m.Payload.RunID, // hub overwrites identity from the token's run
		PipelineRunName: m.Payload.Name,
		TaskName:        task,
		Stream:          stream,
		Chunk:           string(b),
	}
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// --- DAG bookkeeping -------------------------------------------------------

type runSummary struct {
	mu      sync.Mutex
	state   map[string]sdpv1alpha1.TaskRunPhase
	message map[string]string
}

// newTaskSummary seeds every task Pending except names in resumeFrom, which
// the hub has already marked Succeeded in an earlier segment. Those tasks are
// reported back as Succeeded but never executed again.
func newTaskSummary(tasks []sdpv1alpha1.PipelineTaskSpec, resumeFrom ...string) *runSummary {
	done := map[string]bool{}
	for _, name := range resumeFrom {
		done[name] = true
	}
	s := &runSummary{state: map[string]sdpv1alpha1.TaskRunPhase{}, message: map[string]string{}}
	for _, t := range tasks {
		if done[t.Name] {
			s.state[t.Name] = sdpv1alpha1.TaskRunSucceeded
		} else {
			s.state[t.Name] = sdpv1alpha1.TaskRunPending
		}
	}
	return s
}

func (s *runSummary) succeed(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state[name] = sdpv1alpha1.TaskRunSucceeded
}

func (s *runSummary) failIfPending(name, msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state[name] == sdpv1alpha1.TaskRunPending || s.state[name] == sdpv1alpha1.TaskRunRunning {
		s.state[name] = sdpv1alpha1.TaskRunFailed
		s.message[name] = msg
	}
}

func (s *runSummary) failedUpstream(deps []string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range deps {
		if s.state[d] == sdpv1alpha1.TaskRunFailed {
			return true
		}
	}
	return false
}

func (s *runSummary) failedAny() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ph := range s.state {
		if ph == sdpv1alpha1.TaskRunFailed {
			return true
		}
	}
	return false
}

func (s *runSummary) messageFor(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.message[name]
}

// nextReady returns tasks whose dependencies are all satisfied and that are
// still pending — the ready set of the current topological level. Approval
// tasks are never executed by a segment: when one becomes the frontier the
// segment pauses (hub owns the gate). An error signals a pending task whose
// upstream has already failed (dead branch).
func nextReady(tasks []sdpv1alpha1.PipelineTaskSpec, s *runSummary) ([]sdpv1alpha1.PipelineTaskSpec, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ready []sdpv1alpha1.PipelineTaskSpec
	var deadEnd error
	paused := false
	for _, t := range tasks {
		ph := s.state[t.Name]
		if ph != sdpv1alpha1.TaskRunPending {
			continue
		}
		blocked := false
		for _, d := range t.DependsOn {
			switch s.state[d] {
			case sdpv1alpha1.TaskRunFailed:
				deadEnd = fmt.Errorf("task %q depends on failed %q", t.Name, d)
				blocked = true
			case sdpv1alpha1.TaskRunPending, sdpv1alpha1.TaskRunRunning:
				blocked = true
			}
		}
		if blocked {
			continue
		}
		if t.Type == sdpv1alpha1.TaskTypeApproval {
			paused = true
			continue
		}
		if deadEnd == nil {
			s.state[t.Name] = sdpv1alpha1.TaskRunRunning
			ready = append(ready, t)
		}
	}
	if deadEnd != nil {
		return nil, false, deadEnd
	}
	return ready, paused, nil
}

func (s *runSummary) statusFrame(p sdpv1alpha1.ApplyPipelineRunPayload, phase sdpv1alpha1.PipelineRunPhase, msg string) *sdpv1alpha1.StatusUpdatePayload {
	s.mu.Lock()
	defer s.mu.Unlock()
	tasks := make([]sdpv1alpha1.TaskRunStatusSummary, 0, len(p.Spec.Tasks))
	for _, t := range p.Spec.Tasks {
		tasks = append(tasks, sdpv1alpha1.TaskRunStatusSummary{
			Name:    t.Name,
			Phase:   s.state[t.Name],
			Message: s.message[t.Name],
		})
	}
	return &sdpv1alpha1.StatusUpdatePayload{
		TargetID:             p.RunID, // hub overwrites identity from the token's run
		PipelineRunName:      p.Name,
		PipelineRunNamespace: p.Namespace,
		Phase:                phase,
		Message:              msg,
		Tasks:                tasks,
	}
}

// --- real ssh transport -----------------------------------------------------

// cryptoSSHRunner is the production SSHRunner: one connection per script
// (scripts are short-lived; pooling buys nothing inside a single-use Job).
type cryptoSSHRunner struct{}

func (r *cryptoSSHRunner) Run(ctx context.Context, host SSHHost, auth *sshAuth, script string, stdout, stderr io.Writer) (int, error) {
	cfg := &ssh.ClientConfig{
		User:            host.User,
		HostKeyCallback: ssh.InsecureIgnoreHostKey(), // §9.7 目标侧已知主机体系未建；随 vm 接入模型收口
		Timeout:         15 * time.Second,
	}
	if len(auth.KeyPEM) > 0 {
		signer, err := ssh.ParsePrivateKey(auth.KeyPEM)
		if err != nil {
			return -1, fmt.Errorf("parse ssh key: %w", err)
		}
		cfg.Auth = []ssh.AuthMethod{ssh.PublicKeys(signer)}
	} else {
		cfg.Auth = []ssh.AuthMethod{ssh.Password(auth.Password)}
	}

	addr := fmt.Sprintf("%s:%d", host.Host, host.Port)
	if host.Port == 0 {
		addr = fmt.Sprintf("%s:22", host.Host)
	}
	client, err := ssh.Dial("tcp", addr, cfg)
	if err != nil {
		return -1, fmt.Errorf("dial %s: %w", addr, err)
	}
	defer client.Close()

	sess, err := client.NewSession()
	if err != nil {
		return -1, fmt.Errorf("session: %w", err)
	}
	defer sess.Close()

	sess.Stdout = stdout
	sess.Stderr = stderr
	done := make(chan error, 1)
	go func() { done <- sess.Run(script) }()

	select {
	case <-ctx.Done():
		_ = sess.Signal(ssh.SIGKILL) // best-effort; session dies with the connection
		_ = client.Close()
		return -1, ctx.Err()
	case err := <-done:
		if err == nil {
			return 0, nil
		}
		if exitErr, ok := err.(*ssh.ExitError); ok {
			return exitErr.ExitStatus(), nil
		}
		return -1, err
	}
}
