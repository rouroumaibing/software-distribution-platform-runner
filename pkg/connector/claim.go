package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"time"

	runnerapi "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// httpClaimURL converts the WS gateway URL to its HTTP(S) counterpart: the
// claim endpoint is a plain POST (no WebSocket upgrade), so the wss:// scheme
// fed straight to net/http fails with "unsupported protocol scheme".
func httpClaimURL(hubURL string) string {
	switch {
	case strings.HasPrefix(hubURL, "wss://"):
		return "https://" + strings.TrimPrefix(hubURL, "wss://")
	case strings.HasPrefix(hubURL, "ws://"):
		return "http://" + strings.TrimPrefix(hubURL, "ws://")
	default:
		return hubURL
	}
}

// claimedJob mirrors the hub claim endpoint response item: the job payload
// plus its Kind (which handler consumes it) and identifiers
// (coordination-design §2.6 目标态). Kind discriminates the claimable-work
// family: "apply" (run spec; also the empty legacy value), "approve",
// "rollout", "rerun", "cancel" — control commands share the queue since the
// 2026-12-10 consolidation and MUST be routed to their own handlers, not the
// apply path — and "agent_op" (hub-issued exec/upgrade operation, payload
// shape identical to the retired WS push frame).
type claimedJob struct {
	JobID         string          `json:"job_id"`
	PipelineRunID string          `json:"pipeline_run_id"`
	Kind          string          `json:"kind"`
	Payload       json.RawMessage `json:"payload"`
}

// kindMessageType maps a claim response Kind to the runnerproto message type
// whose registered handler consumes that payload shape.
func kindMessageType(kind string) runnerapi.MessageType {
	switch kind {
	case "", "apply":
		return runnerapi.MessageApplyPipelineRun
	case "approve":
		return runnerapi.MessageApproveTask
	case "rollout":
		return runnerapi.MessageRolloutControl
	case "rerun":
		return runnerapi.MessageRerunTask
	case "cancel":
		return runnerapi.MessageCancelPipelineRun
	case "agent_op":
		return runnerapi.MessageAgentOp
	default:
		return ""
	}
}

type claimResponse struct {
	Jobs []claimedJob `json:"jobs"`
}

// RunClaimPoller periodically pulls pending dispatch jobs for this target via
// the hub's HTTP claim endpoint (POST {gateway path}/claims) and feeds each
// payload into the locally registered apply handler. It is the pull track of
// the dual-track delivery: the WS push stays authoritative for instant
// delivery, the poller recovers jobs whose push failed or whose notification
// never arrived (e.g. the runner was offline). Claim occupancy is settled
// atomically hub-side, so the two tracks never hand out the same job twice.
//
// A zero/negative interval disables the poller.
//
// Role after the hub-side pending delivery pump (RunPendingDelivery, 1s
// default): the pump recovers missed pushes within ~1s whenever the target's
// connection is live, so this poller is a pure safety net for pathological
// states only (stale conn-table entry, hub-side data loss). Its interval
// bounds worst-case recovery latency, not the normal delivery path - do not
// tune it down for latency. No jitter by design: claim is a per-target
// indexed lookup, and the fixed period keeps aggregate poll QPS at
// targets/interval even at scale.
func (c *Client) RunClaimPoller(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := c.ClaimOnce(ctx)
			if err != nil {
				log.Printf("connector: claim poll failed: %v", err)
				continue
			}
			if n > 0 {
				log.Printf("connector: claimed %d job(s) via HTTP pull", n)
			}
		}
	}
}

// ClaimOnce performs one claim round and routes every returned payload to
// the handler matching its Kind (apply spec or a control command). It must
// not touch the hub when the apply handler is not wired yet: the hub marks a
// job dispatched as part of a successful claim, so claiming before the
// consumer is ready would drop the job.
func (c *Client) ClaimOnce(ctx context.Context) (int, error) {
	if _, ok := c.handlers[runnerapi.MessageApplyPipelineRun]; !ok {
		return 0, nil
	}

	body, err := json.Marshal(map[string]string{"target": c.targetName})
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, httpClaimURL(c.hubURL)+"/claims", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	// Same identity headers as the WS dial: per-target credential wins after
	// the enroll handshake; legacy deployments keep the shared token.
	req.Header.Set("Authorization", "Bearer "+c.currentToken())
	req.Header.Set("X-Target-Name", c.targetName)
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusNotFound {
		// 401: per-target credential not issued yet (pre-enroll cold start) —
		// the WS handshake will produce it; retry on the next tick.
		return 0, nil
	}
	if resp.StatusCode != http.StatusOK {
		return 0, errUnexpectedStatus(resp.StatusCode)
	}
	var parsed claimResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return 0, err
	}
	for i := range parsed.Jobs {
		job := parsed.Jobs[i]
		// Route by Kind: the apply handler for run specs (and legacy empty
		// kinds), the matching control handler for approve/rollout/rerun/
		// cancel. A kind without a registered handler is logged and skipped —
		// the hub already marked the job dispatched, so re-claiming cannot
		// recover it; the gap is observable in the log instead.
		mt := kindMessageType(job.Kind)
		handler, ok := c.handlers[mt]
		if !ok || mt == "" {
			log.Printf("connector: claimed job %s has unknown kind %q and no handler; skipped", job.JobID, job.Kind)
			continue
		}
		if err := handler(job.Payload); err != nil {
			log.Printf("connector: %s claimed job %s failed: %v", job.Kind, job.JobID, err)
			continue
		}
	}
	return len(parsed.Jobs), nil
}

type statusError struct{ code int }

func (e *statusError) Error() string {
	return "hub claim endpoint returned " + http.StatusText(e.code)
}

func errUnexpectedStatus(code int) error { return &statusError{code: code} }
