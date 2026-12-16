package connector

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCurrentTokenPrecedence(t *testing.T) {
	dir := t.TempDir()
	credFile := filepath.Join(dir, "credential")

	// 凭据文件不存在、无 enroll token → 空 bearer（fail-fast 语义由
	// cmd/runner/main.go 的启动检查承担，connector 层如实返回空串）。
	c := New("wss://hub/gateway/ws", "tg-a")
	if got := c.currentToken(); got != "" {
		t.Fatalf("no credentials = %q, want empty", got)
	}

	// enroll token（凭据文件尚不存在时首拨用 enroll token）。
	c = New("wss://hub/gateway/ws", "tg-a").
		WithEnrollBootstrap("enroll-token", credFile)
	if got := c.currentToken(); got != "enroll-token" {
		t.Fatalf("enroll bootstrap = %q, want enroll-token", got)
	}

	// 凭据文件 > enroll token（首拨成功后的稳态）。
	if err := os.WriteFile(credFile, []byte("per-target-cred\n"), 0o600); err != nil {
		t.Fatalf("seed credential file: %v", err)
	}
	if got := c.currentToken(); got != "per-target-cred" {
		t.Fatalf("persisted credential = %q, want per-target-cred", got)
	}
}

func TestPersistCredentialCreatesDirAndFile(t *testing.T) {
	dir := t.TempDir()
	credFile := filepath.Join(dir, "nested", "credential")

	c := New("wss://hub/gateway/ws", "tg-a").
		WithEnrollBootstrap("enroll-token", credFile)
	c.persistCredential("per-target-cred")

	info, err := os.Stat(credFile)
	if err != nil {
		t.Fatalf("credential file not written: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("credential file mode = %v, want 0600", info.Mode().Perm())
	}
	b, err := os.ReadFile(credFile)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if string(b) != "per-target-cred\n" {
		t.Fatalf("content = %q, want newline-terminated credential", b)
	}
}

func TestPersistCredentialAtomicOverwriteLeavesNoTemp(t *testing.T) {
	dir := t.TempDir()
	credFile := filepath.Join(dir, "credential")

	c := New("wss://hub/gateway/ws", "tg-a").
		WithEnrollBootstrap("enroll-token", credFile)
	c.persistCredential("cred-old")
	c.persistCredential("cred-new")

	if got := c.currentToken(); got != "cred-new" {
		t.Fatalf("after overwrite = %q, want cred-new", got)
	}
	// rename 原子写完成后临时文件必须已被清理（defer os.Remove 对已 rename
	// 的路径是 no-op），目录里只应留下目标凭据文件。
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	for _, e := range entries {
		if e.Name() != "credential" {
			t.Fatalf("unexpected leftover file %q (temp not cleaned)", e.Name())
		}
	}
}

func TestPersistCredentialNoopWithoutFile(t *testing.T) {
	// 未配置 credentialFile（未接 WithEnrollBootstrap）：吞掉凭据不落盘，
	// 首拨继续用 enroll token。
	c := New("wss://hub/gateway/ws", "tg-a")
	c.persistCredential("per-target-cred") // must not panic / write anywhere
	if got := c.currentToken(); got != "" {
		t.Fatalf("after noop persist = %q, want empty (no enroll token configured)", got)
	}
}
