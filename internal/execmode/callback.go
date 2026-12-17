// Package execmode is the runner's execution Job entrypoint (RUNNER-INHUB-
// EXECUTOR-2026-12-17 §3.4): the hub's executor launches this image into a
// short-lived Job instead of deploying runners into target environments. The
// container reads its dispatch payload and connection material from the
// task-scoped Secret (mounted at /var/run/sdp/conn), executes the pipeline
// DAG against the target (kubernetes: CRs into the target cluster; vm: ssh
// script execution), and reports back over the HTTPS exec-callback endpoint
// using the per-run token — the same reflux shapes as the WS track.
package execmode

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// callbackFrame mirrors the hub's executor.CallbackHandler envelope (hub
// internal/executor/callback.go): one frame per POST, kind discriminates the
// payload. Both payload shapes reuse the runnerproto wire types so exec mode
// speaks the same dialect as the gateway WS track.
// SegmentDoneFrame is the runner-side mirror of the hub's executor segment
// frame. It lets the hub retire exactly one dispatch row and re-enter its
// orchestrator without treating a paused segment as a terminal run.
type SegmentDoneFrame struct {
	DispatchJobID string `json:"dispatchJobId"`
	Paused        bool   `json:"paused,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

type callbackFrame struct {
	Kind    string                           `json:"kind"` // "status" | "log" | "segment"
	Status  *sdpv1alpha1.StatusUpdatePayload `json:"status,omitempty"`
	Log     *sdpv1alpha1.LogChunkPayload     `json:"log,omitempty"`
	Segment *SegmentDoneFrame                `json:"segment,omitempty"`
}

// CallbackClient reports run progress to the hub over HTTPS. It implements
// controller.HubConn so the shared reconcilers stream through it unchanged,
// and logstream.Sender (via SendLogChunk) for live pod-log tailing.
type CallbackClient struct {
	base  string // e.g. https://www.sdpworkflow.com — no trailing slash
	runID string
	token string
	http  *http.Client
	// attempts bounds delivery retries for one frame. Status frames are
	// state snapshots (the next reconcile re-sends fresher state), so a
	// short bounded retry is sufficient — the hub's CAS keeps final states
	// absorbing regardless of duplicate or dropped frames.
	attempts int
}

// NewCallbackClient builds the transport. caPEM, when non-empty, roots the
// TLS pool — the hub's certificate is the platform CA (sdp-ca) mounted as
// /var/run/sdp/conn/ca.crt (RUNNER-INHUB §3.4 step 2, 裁决 3 https).
func NewCallbackClient(base, runID, token string, caPEM []byte) (*CallbackClient, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if len(caPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("execmode: no valid certificates in ca.crt (%d bytes)", len(caPEM))
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool}
	}
	return &CallbackClient{
		base:     trimTrailingSlash(base),
		runID:    runID,
		token:    token,
		http:     &http.Client{Transport: transport, Timeout: 15 * time.Second},
		attempts: 3,
	}, nil
}

// Send delivers one protocol frame. MessageStatusUpdate and MessageLogChunk
// map onto the callback envelope; any other type has no exec-mode meaning and
// is dropped with a log line (the exec container runs no agent-op surface).
func (c *CallbackClient) Send(t sdpv1alpha1.MessageType, payload any) error {
	if c == nil {
		// nil client = frames intentionally discarded (unit tests, fire-drills)
		return nil
	}
	frame := callbackFrame{}
	switch t {
	case sdpv1alpha1.MessageStatusUpdate:
		st, ok := payload.(*sdpv1alpha1.StatusUpdatePayload)
		if !ok {
			return fmt.Errorf("execmode: unexpected status payload type %T", payload)
		}
		frame.Kind, frame.Status = "status", st
	case sdpv1alpha1.MessageLogChunk:
		ch, ok := payload.(*sdpv1alpha1.LogChunkPayload)
		if !ok {
			return fmt.Errorf("execmode: unexpected log payload type %T", payload)
		}
		frame.Kind, frame.Log = "log", ch
	case sdpv1alpha1.MessageSegmentDone:
		seg, ok := payload.(*SegmentDoneFrame)
		if !ok {
			return fmt.Errorf("execmode: unexpected segment payload type %T", payload)
		}
		frame.Kind, frame.Segment = "segment", seg
	default:
		log.Printf("execmode: dropping frame type %q (not carried by the callback transport)", t)
		return nil
	}
	return c.postFrame(frame)
}

// SendLogChunk satisfies logstream.Sender so TaskRun log tailing plugs in
// unchanged (controller.connLogSender wraps Send anyway; kept for direct use).
func (c *CallbackClient) SendLogChunk(p sdpv1alpha1.LogChunkPayload) error {
	return c.Send(sdpv1alpha1.MessageLogChunk, &p)
}

// SendSegment reports the end of one hub-enqueued segment.
func (c *CallbackClient) SendSegment(p SegmentDoneFrame) error {
	return c.Send(sdpv1alpha1.MessageSegmentDone, &p)
}

func (c *CallbackClient) postFrame(frame callbackFrame) error {
	body, err := json.Marshal(frame)
	if err != nil {
		return fmt.Errorf("execmode: marshal frame: %w", err)
	}
	url := fmt.Sprintf("%s/api/v1/runs/%s/exec-callback", c.base, c.runID)
	var lastErr error
	for attempt := 1; attempt <= c.attempts; attempt++ {
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		// runner-auth.md §3: the per-run token doubles as the callback
		// credential; the hub re-verifies it covers exactly this run.
		req.Header.Set("Authorization", "Bearer "+c.token)
		resp, err := c.http.Do(req)
		if err == nil {
			switch {
			case resp.StatusCode >= 200 && resp.StatusCode < 300:
				_ = resp.Body.Close()
				return nil
			case resp.StatusCode >= 500:
				lastErr = fmt.Errorf("execmode: callback %s -> %d", url, resp.StatusCode)
				_ = resp.Body.Close()
			default:
				// 4xx is a contract/auth problem — retrying cannot fix it.
				_ = resp.Body.Close()
				return fmt.Errorf("execmode: callback %s -> %d (non-retryable)", url, resp.StatusCode)
			}
		} else {
			lastErr = err
		}
		if attempt < c.attempts {
			time.Sleep(time.Duration(attempt) * time.Second)
		}
	}
	return lastErr
}

func trimTrailingSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
