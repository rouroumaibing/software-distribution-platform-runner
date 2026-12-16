package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	runnerapi "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// hub claim 占坑在 hub 侧原子完成 ⇒ 一次成功 claim 的 payload 必须喂给本地
// apply handler；handler 未就绪时绝不触 hub（否则 job 被标记 dispatched 却
// 无人消费）。
func TestClaimOnceAppliesPayloadToRegisteredHandler(t *testing.T) {
	var hits int32
	payload := map[string]any{"Name": "pr-x", "Namespace": "sdp-run"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		require.Equal(t, "/gateway/ws/claims", r.URL.Path)
		require.Equal(t, "Bearer test-token", r.Header.Get("Authorization"))
		require.Equal(t, "t-1", r.Header.Get("X-Target-Name"))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(claimResponse{Jobs: []claimedJob{{
			JobID:         "job-1",
			PipelineRunID: "run-1",
			Payload:       mustJSON(t, payload),
		}}})
	}))
	defer srv.Close()

	// 首拨形态：凭据文件尚未落盘，claim bearer = enroll token。
	c := New(srv.URL+"/gateway/ws", "t-1").
		WithEnrollBootstrap("test-token", filepath.Join(t.TempDir(), "credential"))
	var applied int32
	c.OnMessage(runnerapi.MessageApplyPipelineRun, func(p json.RawMessage) error {
		atomic.AddInt32(&applied, 1)
		var got map[string]any
		require.NoError(t, json.Unmarshal(p, &got))
		require.Equal(t, "pr-x", got["Name"])
		return nil
	})

	n, err := c.ClaimOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, int32(1), atomic.LoadInt32(&applied))
	require.Equal(t, int32(1), atomic.LoadInt32(&hits))
}

func TestClaimOnceSkipsHubWhenHandlerMissing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("hub must not be hit before the apply handler is registered")
	}))
	defer srv.Close()

	c := New(srv.URL+"/gateway/ws", "t-1")
	n, err := c.ClaimOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, n)
}

// TestClaimOnceRoutesByKind: control-command jobs (approve/rollout/rerun/
// cancel) share the durable queue with run specs since the 2026-12-10
// consolidation — the claim response's Kind field must route each payload to
// its own handler, never to the apply path (a control payload mis-fed to the
// apply handler would materialize a bogus PipelineRun CR).
func TestClaimOnceRoutesByKind(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(claimResponse{Jobs: []claimedJob{
			{JobID: "job-a", PipelineRunID: "run-a", Kind: "apply", Payload: mustJSON(t, map[string]any{"Name": "pr-x"})},
			{JobID: "job-b", PipelineRunID: "run-b", Kind: "approve", Payload: mustJSON(t, map[string]any{"Run": "run-b"})},
			{JobID: "job-c", PipelineRunID: "run-c", Kind: "cancel", Payload: mustJSON(t, map[string]any{"Run": "run-c"})},
			{JobID: "job-d", PipelineRunID: "run-d", Kind: "rollout", Payload: mustJSON(t, map[string]any{"Rollout": "ro-1"})},
			{JobID: "job-e", PipelineRunID: "run-e", Kind: "rerun", Payload: mustJSON(t, map[string]any{"Task": "build"})},
		}})
	}))
	defer srv.Close()

	c := New(srv.URL+"/gateway/ws", "t-1")
	var applied, approved, cancelled, rolled, rerun int32
	c.OnMessage(runnerapi.MessageApplyPipelineRun, func(json.RawMessage) error {
		atomic.AddInt32(&applied, 1)
		return nil
	})
	c.OnMessage(runnerapi.MessageApproveTask, func(json.RawMessage) error {
		atomic.AddInt32(&approved, 1)
		return nil
	})
	c.OnMessage(runnerapi.MessageCancelPipelineRun, func(json.RawMessage) error {
		atomic.AddInt32(&cancelled, 1)
		return nil
	})
	c.OnMessage(runnerapi.MessageRolloutControl, func(json.RawMessage) error {
		atomic.AddInt32(&rolled, 1)
		return nil
	})
	c.OnMessage(runnerapi.MessageRerunTask, func(json.RawMessage) error {
		atomic.AddInt32(&rerun, 1)
		return nil
	})

	n, err := c.ClaimOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, int32(1), atomic.LoadInt32(&applied))
	require.Equal(t, int32(1), atomic.LoadInt32(&approved))
	require.Equal(t, int32(1), atomic.LoadInt32(&cancelled))
	require.Equal(t, int32(1), atomic.LoadInt32(&rolled))
	require.Equal(t, int32(1), atomic.LoadInt32(&rerun))
}

// TestClaimOnceRoutesAgentOp: hub-issued agent ops ride the same claim track
// (coordination-design §2.6, Kind="agent_op") — the payload shape matches the
// retired WS push frame, so it must land in the agentops handler, never the
// apply path.
func TestClaimOnceRoutesAgentOp(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(claimResponse{Jobs: []claimedJob{
			{JobID: "op-1", Kind: "agent_op", Payload: mustJSON(t, map[string]any{"OpID": "op-1", "OpType": "exec", "Detail": "echo hi"})},
		}})
	}))
	defer srv.Close()

	c := New(srv.URL+"/gateway/ws", "t-1")
	var applied, executed int32
	c.OnMessage(runnerapi.MessageApplyPipelineRun, func(json.RawMessage) error {
		atomic.AddInt32(&applied, 1)
		return nil
	})
	c.OnMessage(runnerapi.MessageAgentOp, func(p json.RawMessage) error {
		atomic.AddInt32(&executed, 1)
		var got map[string]any
		require.NoError(t, json.Unmarshal(p, &got))
		require.Equal(t, "op-1", got["OpID"])
		return nil
	})

	n, err := c.ClaimOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, int32(1), atomic.LoadInt32(&executed))
	require.Equal(t, int32(0), atomic.LoadInt32(&applied))
}

// TestClaimOnceSkipsUnknownKind: an unknown kind has no handler — skipped
// with a log line (the hub already marked it dispatched; the gap is
// observable, not silent).
func TestClaimOnceSkipsUnknownKind(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(claimResponse{Jobs: []claimedJob{
			{JobID: "job-x", PipelineRunID: "run-x", Kind: "frobnicate", Payload: mustJSON(t, map[string]any{})},
		}})
	}))
	defer srv.Close()

	c := New(srv.URL+"/gateway/ws", "t-1")
	var applied int32
	c.OnMessage(runnerapi.MessageApplyPipelineRun, func(json.RawMessage) error {
		atomic.AddInt32(&applied, 1)
		return nil
	})

	n, err := c.ClaimOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n, "job counts as handled by the round even when skipped")
	require.Equal(t, int32(0), atomic.LoadInt32(&applied), "unknown kind must not reach the apply handler")
}

func TestClaimOnceToleratesUnauthorized(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := New(srv.URL+"/gateway/ws", "t-1")
	c.OnMessage(runnerapi.MessageApplyPipelineRun, func(p json.RawMessage) error { return nil })
	n, err := c.ClaimOnce(context.Background())
	require.NoError(t, err, "401 = 凭据未换发（enroll 前），静默等下一轮")
	require.Equal(t, 0, n)
}

func TestRunClaimPollerDisabledOnZeroInterval(t *testing.T) {
	c := New("http://unused", "t-1")
	done := make(chan struct{})
	go func() {
		c.RunClaimPoller(context.Background(), 0)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("zero interval must disable the poller immediately")
	}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}
