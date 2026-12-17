package execmode

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// newTestServer captures callback frames; failures counter drives the retry
// path. Path and Authorization are asserted against the hub contract:
// POST {base}/api/v1/runs/{runID}/exec-callback, Bearer <token>.
func newTestServer(t *testing.T, failures *atomic.Int64, got *[][]byte) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/runs/run-1/exec-callback", func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodPost, r.Method)
		require.Equal(t, "Bearer tok-1", r.Header.Get("Authorization"))
		body, _ := io.ReadAll(r.Body)
		if failures != nil && failures.Load() > 0 {
			failures.Add(-1)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		*got = append(*got, body)
		w.WriteHeader(http.StatusOK)
	})
	return httptest.NewServer(mux)
}

func TestCallback_StatusFrameShape(t *testing.T) {
	var got [][]byte
	srv := newTestServer(t, nil, &got)
	defer srv.Close()

	cb, err := NewCallbackClient(srv.URL, "run-1", "tok-1", nil)
	require.NoError(t, err)
	require.NoError(t, cb.Send(sdpv1alpha1.MessageStatusUpdate, &sdpv1alpha1.StatusUpdatePayload{
		PipelineRunName: "pr-1",
		Phase:           sdpv1alpha1.PipelineRunRunning,
	}))
	require.Len(t, got, 1)

	var frame callbackFrame
	require.NoError(t, json.Unmarshal(got[0], &frame))
	require.Equal(t, "status", frame.Kind)
	require.NotNil(t, frame.Status)
	require.Equal(t, sdpv1alpha1.PipelineRunRunning, frame.Status.Phase)
}

func TestCallback_LogFrameShape(t *testing.T) {
	var got [][]byte
	srv := newTestServer(t, nil, &got)
	defer srv.Close()

	cb, _ := NewCallbackClient(srv.URL, "run-1", "tok-1", nil)
	require.NoError(t, cb.SendLogChunk(sdpv1alpha1.LogChunkPayload{TaskName: "build", Chunk: "hi"}))
	require.Len(t, got, 1)

	var frame callbackFrame
	require.NoError(t, json.Unmarshal(got[0], &frame))
	require.Equal(t, "log", frame.Kind)
	require.Equal(t, "build", frame.Log.TaskName)
}

func TestCallback_SegmentFrameShape(t *testing.T) {
	var got [][]byte
	srv := newTestServer(t, nil, &got)
	defer srv.Close()

	cb, _ := NewCallbackClient(srv.URL, "run-1", "tok-1", nil)
	require.NoError(t, cb.SendSegment(SegmentDoneFrame{DispatchJobID: "job-1", Paused: true, Reason: "paused at approval gate"}))
	require.Len(t, got, 1)

	var frame callbackFrame
	require.NoError(t, json.Unmarshal(got[0], &frame))
	require.Equal(t, "segment", frame.Kind)
	require.NotNil(t, frame.Segment)
	require.Equal(t, "job-1", frame.Segment.DispatchJobID)
	require.True(t, frame.Segment.Paused)
}

func TestCallback_RetriesOn5xx(t *testing.T) {
	var got [][]byte
	var failures atomic.Int64
	failures.Store(2) // two 502s before success
	srv := newTestServer(t, &failures, &got)
	defer srv.Close()

	cb, _ := NewCallbackClient(srv.URL, "run-1", "tok-1", nil)
	// Shrink retry backoff for the test.
	cb.attempts = 4
	require.NoError(t, cb.Send(sdpv1alpha1.MessageStatusUpdate, &sdpv1alpha1.StatusUpdatePayload{Phase: sdpv1alpha1.PipelineRunSucceeded}))
	require.Len(t, got, 1)
	require.Zero(t, failures.Load())
}

func TestCallback_4xxNotRetried(t *testing.T) {
	mux := http.NewServeMux()
	var hits atomic.Int64
	mux.HandleFunc("/api/v1/runs/run-1/exec-callback", func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cb, _ := NewCallbackClient(srv.URL, "run-1", "tok-1", nil)
	err := cb.Send(sdpv1alpha1.MessageStatusUpdate, &sdpv1alpha1.StatusUpdatePayload{})
	require.ErrorContains(t, err, "non-retryable")
	require.Equal(t, int64(1), hits.Load()) // exactly one attempt
}

func TestCallback_UnknownFrameTypeDropped(t *testing.T) {
	var got [][]byte
	srv := newTestServer(t, nil, &got)
	defer srv.Close()

	cb, _ := NewCallbackClient(srv.URL, "run-1", "tok-1", nil)
	require.NoError(t, cb.Send(sdpv1alpha1.MessageAgentOp, map[string]string{"x": "y"}))
	require.Empty(t, got)
}

func TestCallback_TrailingSlashBase(t *testing.T) {
	var got [][]byte
	srv := newTestServer(t, nil, &got)
	defer srv.Close()

	cb, _ := NewCallbackClient(srv.URL+"/", "run-1", "tok-1", nil) // double slash from caller
	require.NoError(t, cb.Send(sdpv1alpha1.MessageStatusUpdate, &sdpv1alpha1.StatusUpdatePayload{}))
	require.Len(t, got, 1)
}
