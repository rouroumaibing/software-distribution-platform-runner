package execmode

import (
	"testing"

	"github.com/stretchr/testify/require"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/executor"
)

// TestSyntheticTaskRunBuildsTargetJob proves the k8s path uses the shared
// task Job builder without materialising a TaskRun CR: the generated Job has
// the user image and no owner reference to a platform CR.
func TestSyntheticTaskRunBuildsTargetJob(t *testing.T) {
	payload := sdpv1alpha1.ApplyPipelineRunPayload{
		Name: "pr-1", Namespace: "sdp-run", RunID: "run-12345678", RunToken: "tok-1",
		Spec: sdpv1alpha1.PipelineRunSpec{Tasks: []sdpv1alpha1.PipelineTaskSpec{{
			Name: "Build App", Type: sdpv1alpha1.TaskTypeBuild, Image: "golang:1.27",
			Command: []string{"go"}, Args: []string{"build", "./..."},
		}}},
	}
	task := payload.Spec.Tasks[0]

	tr := syntheticTaskRun(payload, payload.Namespace, task)
	require.Equal(t, "Build App", tr.Spec.TaskName)
	require.Equal(t, "golang:1.27", tr.Spec.Image)
	require.Equal(t, payload.RunID, tr.Spec.HubRunID)
	require.Equal(t, payload.RunToken, tr.Spec.HubRunToken)

	job := executor.NewJobBuilder().Build(tr)
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	require.Equal(t, "golang:1.27", job.Spec.Template.Spec.Containers[0].Image)
	require.Empty(t, job.OwnerReferences, "target task Job must not own/be owned by a platform CR")
	require.Equal(t, payload.Name, job.Labels["sdp.io/pipeline-run"])
	require.Equal(t, "taskrun-"+taskJobName(payload, task), job.Name)
}

func TestSanitizeNameIsKubernetesSafe(t *testing.T) {
	require.Equal(t, "build-app", sanitizeName("Build / App"))
	require.Equal(t, "task", sanitizeName("!!!"))
}
