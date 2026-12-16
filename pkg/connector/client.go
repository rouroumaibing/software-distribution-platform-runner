// Package connector implements the Runner side of the Hub-Spoke long
// connection: an outbound-only WebSocket client that lets this cluster's
// Agent receive dispatched work from the Hub and stream status/logs back,
// without ever exposing this cluster's K8s API server to the Hub.
package connector

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	runnerapi "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// The wire protocol lives in the shared api/v1alpha1 package so the Hub and
// Runner agree on one message format. Callers use runnerapi.MessageType and
// the runnerapi.MessageX constants directly; this package keeps no mirror
// constants.

// ErrOutboxFull is returned by Send when the outbound queue is full; callers
// that must not lose a frame retry it (see Send).
var ErrOutboxFull = errors.New("connector: outbox full")

// Handler processes an inbound message from the Hub. Registered per
// MessageType by whatever wires this package up in cmd/runner/main.go —
// typically the PipelineRun controller for MessageApplyPipelineRun.
type Handler func(payload json.RawMessage) error

// OnConnectFunc is invoked once per (re)connection, immediately after the
// WebSocket is established. The Runner uses it to resync local state with
// the Hub (re-send status for in-flight runs) so work isn't silently lost
// across a connection blip (C-05).
type OnConnectFunc func()

// Client maintains a single outbound connection to the Hub's gateway,
// reconnecting with backoff on any failure. Every reconnect is followed by
// an OnConnect callback so the Runner can resync its state (C-05).
type Client struct {
	hubURL     string
	targetName string
	// Per-instance bootstrap (RUNNER-IDENTITY-1N-2026-12-16): the group-level
	// enroll token from the join bundle plus this replica's cluster-id are
	// traded for a per-instance credential on the first dial; the credential
	// persists at credentialFile and wins over the enroll token thereafter.
	// Each replica owns its cluster-id (GitLab system_id analogue, derived at
	// startup and persisted at clusterIDFile) and its own credential file —
	// replicas never share identity state.
	enrollToken    string
	credentialFile string
	clusterIDFile  string
	clusterID      string

	// handlersMu guards handlers: manager start retries re-register handlers
	// while readLoop dispatch and HTTP claim routing read the map on other
	// goroutines, and an unguarded concurrent map access is a fatal panic.
	handlersMu sync.RWMutex
	handlers   map[runnerapi.MessageType]Handler
	onConnect  OnConnectFunc

	// agentInfo is the one-shot identity frame sent right after every
	// successful (re)connect (RUNNER-REFLUX-SPEC §5). Nil means "old runner
	// behavior" — no agent_info frame is emitted.
	agentInfo *runnerapi.AgentInfoPayload

	conn   *websocket.Conn
	outbox chan runnerapi.Message
}

func New(hubURL, targetName string) *Client {
	return &Client{
		hubURL:     hubURL,
		targetName: targetName,
		handlers:   make(map[runnerapi.MessageType]Handler),
		outbox:     make(chan runnerapi.Message, 256),
	}
}

// WithEnrollBootstrap wires group-token bootstrap (RUNNER-IDENTITY-1N-2026-12-16
// §3 runner state): on the first dial the enroll token (from the join bundle)
// rides as the bearer together with this replica's cluster-id header; the hub
// upserts the instance row and returns the per-instance credential on the 101
// response header (X-SDP-Runner-Credential), which the connector persists at
// credentialFile (0600) and prefers for every later dial. Empty enrollToken
// or empty credentialFile disables the bootstrap path.
func (c *Client) WithEnrollBootstrap(enrollToken, credentialFile string) *Client {
	c.enrollToken = enrollToken
	c.credentialFile = credentialFile
	if c.clusterIDFile == "" && credentialFile != "" {
		// Default: keep the instance identity next to the credential — one
		// state directory per replica.
		c.clusterIDFile = filepath.Join(filepath.Dir(credentialFile), "cluster_id")
	}
	return c
}

// WithClusterIDFile overrides the cluster-id persistence path. The cluster-id
// is the replica's instance identity (GitLab system_id analogue): derived once
// at startup, persisted, and reused across restarts so the hub keeps one
// runner_instances row per replica. Empty path keeps the identity in memory
// only (each process run is then a fresh instance).
func (c *Client) WithClusterIDFile(path string) *Client {
	c.clusterIDFile = path
	return c
}

// ensureClusterID resolves this replica's cluster-id: persisted file first,
// else mint one (128-bit random hex) and persist it. Best effort — a persist
// failure is loud but not fatal: the in-memory value still works this run,
// the next run just enrolls as a new instance.
func (c *Client) ensureClusterID() {
	if c.clusterID != "" {
		return
	}
	if c.clusterIDFile != "" {
		if b, err := os.ReadFile(c.clusterIDFile); err == nil {
			if id := strings.TrimSpace(string(b)); id != "" {
				c.clusterID = id
				return
			}
		}
	}
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		log.Printf("connector: WARNING cannot mint cluster-id: %v (dials may 401 until a token is present)", err)
		return
	}
	c.clusterID = hex.EncodeToString(buf)
	if c.clusterIDFile != "" {
		if err := writeFileAtomic(c.clusterIDFile, c.clusterID+"\n", 0o600); err != nil {
			log.Printf("connector: WARNING cannot persist cluster-id at %s: %v (identity stays in memory this run)", c.clusterIDFile, err)
			return
		}
	}
	log.Printf("connector: runner instance cluster-id %s (stored at %s)", c.clusterID, c.clusterIDFile)
}

// currentToken picks the bearer for this dial: persisted per-instance
// credential > group enroll token.
func (c *Client) currentToken() string {
	if c.credentialFile != "" {
		if b, err := os.ReadFile(c.credentialFile); err == nil {
			if tok := strings.TrimSpace(string(b)); tok != "" {
				return tok
			}
		}
	}
	return c.enrollToken
}

// writeFileAtomic stores content at path via same-directory temp file +
// rename: the live path is either absent or complete, never a partial or
// truncated write (every reader — dial and claim paths — re-reads the file
// on every use).
func writeFileAtomic(path, content string, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".sdp-identity-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename
	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// persistCredential stores the hub-issued per-instance credential for all
// future dials. Best effort, but a failure is loud: the group enroll token
// may expire or be revoked, so without the file the next dial would 401 and
// only the operator's re-issue recovers.
func (c *Client) persistCredential(cred string) {
	if c.credentialFile == "" || cred == "" {
		return
	}
	if err := writeFileAtomic(c.credentialFile, cred+"\n", 0o600); err != nil {
		log.Printf("connector: WARNING cannot store per-instance credential at %s: %v (next dial may 401 until the operator re-issues)", c.credentialFile, err)
		return
	}
	log.Printf("connector: per-instance credential stored at %s", c.credentialFile)
}

// WithAgentInfo sets the identity frame (RUNNER-REFLUX-SPEC §5) emitted once
// per (re)connect. cmd/runner/main.go fills AgentVersion from ldflags; OS /
// Arch / GoVersion default from runtime here when left empty.
func (c *Client) WithAgentInfo(info runnerapi.AgentInfoPayload) *Client {
	if info.OS == "" {
		info.OS = runtime.GOOS
	}
	if info.Arch == "" {
		info.Arch = runtime.GOARCH
	}
	if info.GoVersion == "" {
		info.GoVersion = runtime.Version()
	}
	c.agentInfo = &info
	return c
}

// OnMessage registers a handler for an inbound message type. Safe to call
// while readLoop dispatch and claim routing run on other goroutines: the
// handler map is guarded by handlersMu.
func (c *Client) OnMessage(t runnerapi.MessageType, h Handler) {
	c.handlersMu.Lock()
	defer c.handlersMu.Unlock()
	c.handlers[t] = h
}

// handlerFor returns the handler registered for t, if any.
func (c *Client) handlerFor(t runnerapi.MessageType) (Handler, bool) {
	c.handlersMu.RLock()
	defer c.handlersMu.RUnlock()
	h, ok := c.handlers[t]
	return h, ok
}

// NotifyJobsHandler returns the handler for the hub's "work is waiting" ping
// (coordination-design §2.6 target state): trigger one immediate claim round
// so a notify lands in execution within milliseconds instead of waiting for
// the poll tick. The consumer (apply handler) check runs on every invocation
// — a notify wired before the manager registers its apply handler must go
// live once that registration lands, not stay a no-op forever. Safe under
// notification storms: claims are settled hub-side by MarkDispatching
// occupancy, so redundant rounds collapse to no-ops.
func (c *Client) NotifyJobsHandler() Handler {
	return func(json.RawMessage) error {
		if _, ok := c.handlerFor(runnerapi.MessageApplyPipelineRun); !ok {
			return nil
		}
		go func() {
			n, err := c.ClaimOnce(context.Background())
			if err != nil {
				log.Printf("connector: claim after notify failed: %v", err)
				return
			}
			if n > 0 {
				log.Printf("connector: claimed %d job(s) after notify", n)
			}
		}()
		return nil
	}
}

// CredentialRotateHandler returns the handler for the hub's per-target
// credential rotation frame (RUNNER-ENROLL-ONLY-2026-12-16 §1): persist the
// new credential (atomic write at credentialFile, 0600) and ack with the
// credential's fingerprint so the hub can clear its grace column. A payload
// whose fingerprint does not match its own credential is dropped — the two
// fields must be self-consistent before anything touches disk. A persist
// failure is loud but not fatal: the hub keeps the superseded credential in
// its grace column, so the next dial still authenticates and the rotation
// repeats.
func (c *Client) CredentialRotateHandler() Handler {
	return func(payload json.RawMessage) error {
		var p runnerapi.CredentialRotatePayload
		if err := json.Unmarshal(payload, &p); err != nil {
			log.Printf("connector: credential rotate payload decode failed: %v", err)
			return nil // malformed frame: ack nothing, keep the old credential
		}
		if p.Credential == "" {
			log.Printf("connector: credential rotate frame without credential — ignored")
			return nil
		}
		if fp := credentialFingerprint(p.Credential); fp != p.Fingerprint {
			log.Printf("connector: credential rotate fingerprint mismatch (%q vs %q) — frame ignored", p.Fingerprint, fp)
			return nil
		}
		c.persistCredential(p.Credential)
		if err := c.Send(runnerapi.MessageCredentialAck, runnerapi.CredentialAckPayload{Fingerprint: p.Fingerprint}); err != nil {
			log.Printf("connector: credential ack send failed: %v", err)
		}
		return nil
	}
}

// credentialFingerprint mirrors the hub's CredentialFingerprint: the sha256
// hex prefix (16 chars) over the plaintext credential. The algorithm is part
// of the wire contract; changing it on one side only breaks every rotation.
func credentialFingerprint(cred string) string {
	sum := sha256.Sum256([]byte(cred))
	return hex.EncodeToString(sum[:])[:16]
}

// OnConnect registers a callback fired on every successful (re)connection.
// The hub already runs DrainTarget on connect; this is the Runner-side
// counterpart that re-asserts local state upstream.
func (c *Client) OnConnect(fn OnConnectFunc) {
	c.onConnect = fn
}

// Send queues a message for delivery to the Hub; safe to call from
// multiple goroutines (e.g. several TaskRun reconciles reporting status
// concurrently). Non-blocking: when the outbox is full it returns
// ErrOutboxFull instead of parking the caller — every report path in the
// process (reconcile loops, log tailing, op executors) shares this channel,
// and blocking here would pile up goroutines during a connection stall.
// A full outbox is a transient window (the pump drains it as soon as the
// connection serves a write), so terminal-state senders retry; fire-and-
// forget telemetry (heartbeat, log chunks) may drop a frame, and the
// OnConnect resync (C-05) re-asserts non-terminal state after a reconnect.
func (c *Client) Send(t runnerapi.MessageType, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	select {
	case c.outbox <- runnerapi.Message{Type: t, Payload: raw}:
		return nil
	default:
		return ErrOutboxFull
	}
}

// Run blocks until ctx is cancelled, maintaining the connection and
// reconnecting with exponential backoff (capped at 30s) on any failure.
// Intended to be started as a goroutine from cmd/runner/main.go, running
// alongside the controller-runtime manager.
func (c *Client) Run(ctx context.Context) {
	backoff := time.Second
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if err := c.connectAndServe(ctx); err != nil {
			log.Printf("connector: connection lost: %v (retrying in %s)", err, backoff)
			time.Sleep(backoff)
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second
	}
}

func (c *Client) connectAndServe(ctx context.Context) error {
	// Identity resolved per dial: after the first group-token handshake the
	// persisted per-instance credential wins; before it, the enroll token
	// itself. X-Cluster-Id rides every dial so the hub can correlate the
	// instance row on the enroll path (RUNNER-IDENTITY-1N-2026-12-16 §5).
	c.ensureClusterID()
	header := map[string][]string{
		"Authorization": {"Bearer " + c.currentToken()},
		"X-Target-Name": {c.targetName},
	}
	if c.clusterID != "" {
		header["X-Cluster-Id"] = []string{c.clusterID}
	}
	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, c.hubURL, header)
	if err != nil {
		return err
	}
	// Group-token handshake: the hub enrolled this cluster-id and hands back
	// the per-instance credential on the 101 response; store it so every
	// later dial (reconnects here, cold starts elsewhere) uses it.
	if resp != nil {
		c.persistCredential(resp.Header.Get("X-SDP-Runner-Credential"))
	}
	defer conn.Close()
	c.conn = conn

	// Identity frame first (RUNNER-REFLUX-SPEC §5): the hub records
	// agent_version before any resync traffic, so an upgrade followed by a
	// reconnect reports the new version as the very first statement this
	// binary makes.
	if c.agentInfo != nil {
		if err := c.Send(runnerapi.MessageAgentInfo, *c.agentInfo); err != nil {
			log.Printf("connector: agent_info send failed: %v", err)
		}
	}

	// We just (re)established the long connection. Fire the resync hook so
	// the Runner re-asserts its local state with the Hub (C-05). The hub
	// side runs DrainTarget on connect; this is the Runner counterpart.
	if c.onConnect != nil {
		c.onConnect()
	}

	readErr := make(chan error, 1)
	go c.readLoop(conn, readErr)

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-readErr:
			return err
		case <-heartbeat.C:
			_ = c.Send(runnerapi.MessageHeartbeat, map[string]string{"target": c.targetName})
		case msg := <-c.outbox:
			// A stalled (half-open) connection must surface as an error and
			// trigger reconnect instead of wedging the pump forever; 10s is
			// well above normal RTT jitter (see features/connector-backpressure.md).
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteJSON(msg); err != nil {
				return err
			}
		}
	}
}

func (c *Client) readLoop(conn *websocket.Conn, errCh chan<- error) {
	for {
		var msg runnerapi.Message
		if err := conn.ReadJSON(&msg); err != nil {
			log.Printf("connector: readLoop error: %v", err)
			errCh <- err
			return
		}
		handler, ok := c.handlerFor(msg.Type)
		if !ok {
			log.Printf("connector: no handler registered for message type %q", msg.Type)
			continue
		}
		if err := handler(msg.Payload); err != nil {
			log.Printf("connector: handler for %q failed: %v", msg.Type, err)
		}
	}
}
