package execmode

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// fakeSSHRunner records script executions per task and returns canned codes.
type fakeSSHRunner struct {
	mu    sync.Mutex
	calls []string // task names in execution order
	codes map[string]int
}

func (f *fakeSSHRunner) Run(_ context.Context, _ SSHHost, _ *sshAuth, script string, stdout, _ io.Writer) (int, error) {
	name := scriptTaskName(script)
	f.mu.Lock()
	f.calls = append(f.calls, name)
	code := f.codes[name]
	f.mu.Unlock()
	if code == 0 {
		_, _ = stdout.Write([]byte("ok " + name))
	}
	return code, nil
}

// scriptTaskName pulls the task identity the script builder plants in the
// workdir path (/tmp/sdp-exec-<runid>/<taskname>).
func scriptTaskName(script string) string {
	// The script's first `cd` enters the task workdir (<root>/<task>).
	for _, line := range strings.Split(script, "\n") {
		if strings.HasPrefix(line, "cd ") {
			parts := strings.Fields(line)
			last := strings.Trim(parts[len(parts)-1], `"`)
			return filepath.Base(last)
		}
	}
	return ""
}

func vmFixture(tasks []sdpv1alpha1.PipelineTaskSpec, resumeFrom ...string) (*vmExec, *fakeSSHRunner) {
	m := &connMaterial{
		Payload: sdpv1alpha1.ApplyPipelineRunPayload{
			Name:       "pr-1",
			RunID:      "run-1",
			ResumeFrom: resumeFrom,
			Spec:       sdpv1alpha1.PipelineRunSpec{Tasks: tasks},
		},
		SSHHosts: []SSHHost{{Host: "10.0.0.5", Port: 22, User: "root"}},
	}
	fake := &fakeSSHRunner{codes: map[string]int{}}
	v := newVMExec(m, nil) // callback client unused: frames only asserted via summary
	v.runner = fake
	return v, fake
}

func lastScript(v *vmExec, task string) string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.scripts[task]
}

func TestVM_ExitCodeZeroSucceeds(t *testing.T) {
	v, fake := vmFixture([]sdpv1alpha1.PipelineTaskSpec{
		{Name: "build", Type: sdpv1alpha1.TaskTypeBuild, Command: []string{"make", "all"}},
	})
	_, err := v.run(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"build"}, fake.calls)
	require.Equal(t, sdpv1alpha1.TaskRunSucceeded, summaryPhase(v, "build"))
}

func TestVM_NonZeroExitFailsWithCode(t *testing.T) {
	v, fake := vmFixture([]sdpv1alpha1.PipelineTaskSpec{
		{Name: "test", Type: sdpv1alpha1.TaskTypeTest, Command: []string{"make", "test"}},
	})
	fake.codes["test"] = 2 // design §6 gate 2: exit 2 -> failed, code in message
	_, err := v.run(context.Background())
	require.NoError(t, err)
	ph, msg := summaryPhaseMessage(v, "test")
	require.Equal(t, sdpv1alpha1.TaskRunFailed, ph)
	require.Contains(t, msg, "2")
}

func TestVM_DependencyOrderAndFailureSkip(t *testing.T) {
	v, fake := vmFixture([]sdpv1alpha1.PipelineTaskSpec{
		{Name: "build", Type: sdpv1alpha1.TaskTypeBuild, Command: []string{"make"}},
		{Name: "deploy", Type: sdpv1alpha1.TaskTypeRelease, DependsOn: []string{"build"}, Command: []string{"deploy"}},
		{Name: "smoke", Type: sdpv1alpha1.TaskTypeTest, DependsOn: []string{"deploy"}, Command: []string{"smoke"}},
	})
	fake.codes["build"] = 1 // build fails -> deploy/smoke must never reach ssh
	_, err := v.run(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"build"}, fake.calls)
	require.Equal(t, sdpv1alpha1.TaskRunFailed, summaryPhase(v, "deploy"))
	require.Equal(t, sdpv1alpha1.TaskRunFailed, summaryPhase(v, "smoke"))
}

func TestVM_ApprovalGatePausesSegment(t *testing.T) {
	v, fake := vmFixture([]sdpv1alpha1.PipelineTaskSpec{
		{Name: "gate", Type: sdpv1alpha1.TaskTypeApproval, Command: []string{"noop"}},
	})
	paused, err := v.run(context.Background())
	require.NoError(t, err)
	require.True(t, paused, "approval gate pauses the segment for hub-side decision")
	ph, _ := summaryPhaseMessage(v, "gate")
	require.Equal(t, sdpv1alpha1.TaskRunPending, ph)
	require.Empty(t, fake.calls) // never reached ssh
}

func TestVM_ResumeFromSkipsCompletedTasks(t *testing.T) {
	v, fake := vmFixture([]sdpv1alpha1.PipelineTaskSpec{
		{Name: "build", Type: sdpv1alpha1.TaskTypeBuild, Command: []string{"build"}},
		{Name: "test", Type: sdpv1alpha1.TaskTypeTest, DependsOn: []string{"build"}, Command: []string{"test"}},
	}, "build")
	paused, err := v.run(context.Background())
	require.NoError(t, err)
	require.False(t, paused)
	require.Equal(t, []string{"test"}, fake.calls, "completed task must not be re-executed")
	require.Equal(t, sdpv1alpha1.TaskRunSucceeded, summaryPhase(v, "build"))
}

func TestVM_ScriptPathWithoutRepoRejected(t *testing.T) {
	v, fake := vmFixture([]sdpv1alpha1.PipelineTaskSpec{
		{Name: "s", Type: sdpv1alpha1.TaskTypeBuild, ScriptPath: "build.sh"},
	})
	_, err := v.run(context.Background())
	require.NoError(t, err)
	ph, msg := summaryPhaseMessage(v, "s")
	require.Equal(t, sdpv1alpha1.TaskRunFailed, ph)
	require.Contains(t, msg, "repo source")
	require.Empty(t, fake.calls)
}

func TestVM_ScriptPathWithRepoClonesThenRuns(t *testing.T) {
	v, fake := vmFixture([]sdpv1alpha1.PipelineTaskSpec{
		{
			Name: "build", Type: sdpv1alpha1.TaskTypeBuild,
			Repo:       &sdpv1alpha1.RepoSource{URL: "https://git.example.com/o/r.git", Ref: "abc123"},
			ScriptPath: "ci/build.sh", ScriptArgs: []string{"beta"},
		},
	})
	_, err := v.run(context.Background())
	require.NoError(t, err)
	require.Len(t, fake.calls, 1)
	script := lastScript(v, "build")
	require.Contains(t, script, "git clone")
	require.Contains(t, script, "abc123")
	require.Contains(t, script, `"ci/build.sh"`)
	require.Contains(t, script, `'beta'`)
}

func TestVM_SerialStageRunsOneAtATime(t *testing.T) {
	v, fake := vmFixture([]sdpv1alpha1.PipelineTaskSpec{
		{Name: "a", Type: sdpv1alpha1.TaskTypeBuild, ExecutionMode: sdpv1alpha1.ExecutionModeSerial, Command: []string{"a"}},
		{Name: "b", Type: sdpv1alpha1.TaskTypeBuild, ExecutionMode: sdpv1alpha1.ExecutionModeSerial, Command: []string{"b"}},
	})
	_, err := v.run(context.Background())
	require.NoError(t, err)
	require.Len(t, fake.calls, 2)
	require.Equal(t, "a", fake.calls[0])
	require.Equal(t, "b", fake.calls[1])
}

// --- summary accessors ------------------------------------------------------

func summaryPhase(v *vmExec, task string) sdpv1alpha1.TaskRunPhase {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.summary.state[task]
}

func summaryPhaseMessage(v *vmExec, task string) (sdpv1alpha1.TaskRunPhase, string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.summary.state[task], v.summary.message[task]
}
