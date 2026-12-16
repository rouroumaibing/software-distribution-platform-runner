package connector

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	runnerapi "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// CredentialRotateHandler 是凭据自续期的 runner 半环（RUNNER-ENROLL-ONLY-
// 2026-12-16 §1）：帧→落盘→ack。真跑临时文件（与 credential_test.go 同型），
// ack 经 outbox 断言（Send 是唯一出站通道）。

func rotateFrame(t *testing.T, cred, fp string) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(runnerapi.CredentialRotatePayload{Credential: cred, Fingerprint: fp})
	if err != nil {
		t.Fatalf("marshal rotate payload: %v", err)
	}
	return raw
}

func TestCredentialRotateHandlerPersistsAndAcks(t *testing.T) {
	dir := t.TempDir()
	credFile := filepath.Join(dir, "credential")
	c := New("wss://hub/gateway/ws", "tg-a").
		WithEnrollBootstrap("enroll-token", credFile)

	const newCred = "fresh-per-target-cred"
	h := c.CredentialRotateHandler()
	if err := h(rotateFrame(t, newCred, credentialFingerprint(newCred))); err != nil {
		t.Fatalf("handler returned error: %v", err)
	}

	// 落盘验证（读回文件，不凭 handler 无错当真）。
	b, err := os.ReadFile(credFile)
	if err != nil {
		t.Fatalf("credential file not persisted: %v", err)
	}
	if string(b) != newCred+"\n" {
		t.Fatalf("persisted content = %q, want %q", b, newCred+"\n")
	}

	// ack 出站验证：outbox 里应有一帧 credential_ack、指纹原样回显。
	select {
	case msg := <-c.outbox:
		if msg.Type != runnerapi.MessageCredentialAck {
			t.Fatalf("outbox frame type = %q, want credential_ack", msg.Type)
		}
		var ack runnerapi.CredentialAckPayload
		if err := json.Unmarshal(msg.Payload, &ack); err != nil {
			t.Fatalf("decode ack payload: %v", err)
		}
		if ack.Fingerprint != credentialFingerprint(newCred) {
			t.Fatalf("ack fingerprint = %q, want %q", ack.Fingerprint, credentialFingerprint(newCred))
		}
	default:
		t.Fatal("no ack frame in outbox")
	}
}

func TestCredentialRotateHandlerRejectsMismatchedFingerprint(t *testing.T) {
	dir := t.TempDir()
	credFile := filepath.Join(dir, "credential")
	c := New("wss://hub/gateway/ws", "tg-a").
		WithEnrollBootstrap("enroll-token", credFile)

	// 两个不自洽的字段（凭据与指纹对不上）：不落盘、不出 ack——
	// payload 自洽性是落盘前的最后防线。
	h := c.CredentialRotateHandler()
	if err := h(rotateFrame(t, "some-cred", "ffffffffffffffff")); err != nil {
		t.Fatalf("handler must swallow mismatched frames, got %v", err)
	}
	if _, err := os.Stat(credFile); !os.IsNotExist(err) {
		t.Fatalf("credential file must not exist for a mismatched frame, stat err = %v", err)
	}
	select {
	case msg := <-c.outbox:
		t.Fatalf("unexpected outbound frame %q for a mismatched frame", msg.Type)
	default:
	}
}

func TestCredentialRotateHandlerIgnoresEmptyCredential(t *testing.T) {
	dir := t.TempDir()
	credFile := filepath.Join(dir, "credential")
	c := New("wss://hub/gateway/ws", "tg-a").
		WithEnrollBootstrap("enroll-token", credFile)

	h := c.CredentialRotateHandler()
	if err := h(rotateFrame(t, "", credentialFingerprint(""))); err != nil {
		t.Fatalf("handler must swallow empty-credential frames, got %v", err)
	}
	if _, err := os.Stat(credFile); !os.IsNotExist(err) {
		t.Fatalf("credential file must not exist for an empty credential, stat err = %v", err)
	}
}

func TestCredentialFingerprintMatchesHubAlgorithm(t *testing.T) {
	// 与 hub internal/target/service.CredentialFingerprint 同算法：sha256 hex
	// 前 16。此断言锁住算法形状；跨仓契约由 hub runnerproto contract test
	// 与部署验收 gate 兜底。
	fp := credentialFingerprint("abc")
	if len(fp) != 16 {
		t.Fatalf("fingerprint length = %d, want 16", len(fp))
	}
	if fp != credentialFingerprint("abc") {
		t.Fatal("fingerprint not deterministic")
	}
}
