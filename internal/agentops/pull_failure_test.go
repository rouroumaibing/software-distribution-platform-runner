package agentops

// pullFailure 单测：pod 等待原因 → (image, reason) 的纯函数 envelope。
// 真源 = handler.go pullStuckReasons；覆盖 init/普通容器、running 视为拉取已过、
// spec 缺失时回退容器名。

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func waitingStatus(name, reason string) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name: name,
		State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: "back-off pulling image"},
		},
	}
}

func podWith(specContainers, initSpec []corev1.Container, statusContainers, initStatus []corev1.ContainerStatus) corev1.Pod {
	pod := corev1.Pod{
		Spec: corev1.PodSpec{Containers: specContainers, InitContainers: initSpec},
	}
	pod.Status.ContainerStatuses = statusContainers
	pod.Status.InitContainerStatuses = initStatus
	return pod
}

func TestPullFailureDetectsImagePullBackOff(t *testing.T) {
	pods := []corev1.Pod{podWith(
		[]corev1.Container{{Name: "exec", Image: "harbor.sdpworkflow.com/sdp/busybox:1.36"}},
		nil,
		[]corev1.ContainerStatus{waitingStatus("exec", "ImagePullBackOff")},
		nil,
	)}
	img, reason := pullFailure(pods)
	if img != "harbor.sdpworkflow.com/sdp/busybox:1.36" || reason != "ImagePullBackOff" {
		t.Errorf("pullFailure = (%q, %q), want (busybox ref, ImagePullBackOff)", img, reason)
	}
}

func TestPullFailureDetectsErrImagePullOnKubectlImage(t *testing.T) {
	pods := []corev1.Pod{podWith(
		[]corev1.Container{{Name: "upgrade", Image: "harbor.sdpworkflow.com/sdp/kubectl:1.30"}},
		nil,
		[]corev1.ContainerStatus{waitingStatus("upgrade", "ErrImagePull")},
		nil,
	)}
	img, reason := pullFailure(pods)
	if img != "harbor.sdpworkflow.com/sdp/kubectl:1.30" || reason != "ErrImagePull" {
		t.Errorf("pullFailure = (%q, %q), want (kubectl ref, ErrImagePull)", img, reason)
	}
}

func TestPullFailureDetectsContainerConfigError(t *testing.T) {
	pods := []corev1.Pod{podWith(
		[]corev1.Container{{Name: "exec", Image: "harbor.sdpworkflow.com/sdp/busybox:1.36"}},
		nil,
		[]corev1.ContainerStatus{waitingStatus("exec", "CreateContainerConfigError")},
		nil,
	)}
	if img, _ := pullFailure(pods); img == "" {
		t.Errorf("pullFailure = empty, want CreateContainerConfigError detected")
	}
}

func TestPullFailureIgnoresRunningContainer(t *testing.T) {
	running := corev1.ContainerStatus{Name: "exec"}
	running.State.Running = &corev1.ContainerStateRunning{}
	pods := []corev1.Pod{podWith(
		[]corev1.Container{{Name: "exec", Image: "harbor.sdpworkflow.com/sdp/busybox:1.36"}},
		nil,
		[]corev1.ContainerStatus{running},
		nil,
	)}
	if img, reason := pullFailure(pods); img != "" || reason != "" {
		t.Errorf("pullFailure = (%q, %q), want empty for a running container", img, reason)
	}
}

func TestPullFailureIgnoresCrashLoopBackOff(t *testing.T) {
	pods := []corev1.Pod{podWith(
		[]corev1.Container{{Name: "exec", Image: "harbor.sdpworkflow.com/sdp/busybox:1.36"}},
		nil,
		[]corev1.ContainerStatus{waitingStatus("exec", "CrashLoopBackOff")},
		nil,
	)}
	if img, _ := pullFailure(pods); img != "" {
		t.Errorf("pullFailure = %q, want empty — CrashLoopBackOff belongs to the JobFailed class", img)
	}
}

func TestPullFailureDetectsInitContainerPullStuck(t *testing.T) {
	pods := []corev1.Pod{podWith(
		[]corev1.Container{{Name: "exec", Image: "harbor.sdpworkflow.com/sdp/busybox:1.36"}},
		[]corev1.Container{{Name: "init-pull", Image: "harbor.sdpworkflow.com/sdp/kubectl:1.30"}},
		nil,
		[]corev1.ContainerStatus{waitingStatus("init-pull", "ImagePullBackOff")},
	)}
	img, reason := pullFailure(pods)
	if img != "harbor.sdpworkflow.com/sdp/kubectl:1.30" || reason != "ImagePullBackOff" {
		t.Errorf("pullFailure = (%q, %q), want (kubectl ref, ImagePullBackOff) from init container", img, reason)
	}
}

func TestPullFailureNoPods(t *testing.T) {
	if img, reason := pullFailure(nil); img != "" || reason != "" {
		t.Errorf("pullFailure(nil) = (%q, %q), want empty", img, reason)
	}
}
