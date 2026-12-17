package execmode

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// ConnDir is where the hub's executor mounts the task-scoped Secret
// (hub internal/executor/k8s_driver.go buildSecret — the mount contract).
const ConnDir = "/var/run/sdp/conn"

// SSHHost is one endpoint of the vm host inventory (ssh_hosts.json). Field
// tags match the hub-side executor.SSHHost JSON tags — keep them in sync.
type SSHHost struct {
	Host string `json:"host"`
	Port int    `json:"port"`
	User string `json:"user"`
}

// connMaterial is everything the Secret hands the container: the dispatch
// payload plus the target connection material selected by the hub at launch.
type connMaterial struct {
	Payload     sdpv1alpha1.ApplyPipelineRunPayload
	CAPEM       []byte    // ca.crt (platform CA, callback trust anchor)
	Kubeconfig  []byte    // kubernetes targets only
	SSHHosts    []SSHHost // vm targets only
	SSHKeyPEM   []byte    // vm: private key material (nil when password auth)
	SSHPassword string    // vm: password fallback ("" when key auth)
}

// loadConn reads the mounted Secret. Missing optional files are empty;
// payload.json is mandatory — without it the Job must fail fast so the hub's
// reap/retry path reschedules instead of the container idling to timeout.
func loadConn(dir string) (*connMaterial, error) {
	m := &connMaterial{}
	raw, err := os.ReadFile(filepath.Join(dir, "payload.json"))
	if err != nil {
		return nil, fmt.Errorf("execmode: read payload.json: %w", err)
	}
	if err := json.Unmarshal(raw, &m.Payload); err != nil {
		return nil, fmt.Errorf("execmode: parse payload.json: %w", err)
	}
	m.CAPEM, _ = os.ReadFile(filepath.Join(dir, "ca.crt"))
	m.Kubeconfig, _ = os.ReadFile(filepath.Join(dir, "kubeconfig"))
	if hostsRaw, err := os.ReadFile(filepath.Join(dir, "ssh_hosts.json")); err == nil {
		if err := json.Unmarshal(hostsRaw, &m.SSHHosts); err != nil {
			return nil, fmt.Errorf("execmode: parse ssh_hosts.json: %w", err)
		}
	}
	m.SSHKeyPEM, _ = os.ReadFile(filepath.Join(dir, "ssh_key"))
	if pw, err := os.ReadFile(filepath.Join(dir, "ssh_password")); err == nil {
		m.SSHPassword = string(pw)
	}
	return m, nil
}
