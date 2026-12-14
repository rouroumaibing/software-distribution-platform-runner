// Command runner is the entrypoint deployed into each managed cluster: one
// binary that's both a controller-runtime manager (running
// PipelineRunReconciler/TaskRunReconciler/RolloutReconciler) and a
// connector.Client maintaining the outbound long connection back to the Hub.
package main

import (
	"context"
	"log"
	"os"
	"time"

	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	sdpv1alpha1 "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
	"github.com/rouroumaibing/software-distribution-platform-runner/internal/agentops"
	"github.com/rouroumaibing/software-distribution-platform-runner/internal/controller"
	"github.com/rouroumaibing/software-distribution-platform-runner/internal/dispatch"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/connector"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/executor"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/logging"
	"github.com/rouroumaibing/software-distribution-platform-runner/pkg/metrics"
)

// maxManagerStartAttempts bounds how many times we retry building/starting the
// controller-runtime manager before giving up (D-01). A transient cache-sync
// timeout during a hub rollout that briefly partitions the cluster is absorbed
// within this window; a permanently-wedged manager (CRD removed, RBAC revoked)
// eventually exits non-zero so the pod CrashLoopBackOffs and the real error
// surfaces in logs instead of the runner silently spinning forever.
const maxManagerStartAttempts = 10

// runnerVersion is the binary's self-reported version, injected at build time
// via -ldflags "-X main.runnerVersion=vX.Y.Z" (RUNNER-REFLUX-SPEC §5). "dev"
// is the honest default for un-tagged local builds.
var runnerVersion = "dev"

// buildDate is the build-time timestamp (ldflags -X main.buildDate), reported
// alongside runnerVersion for support diagnostics. "dev" keeps local runs honest.
var buildDate = "dev"

func main() {
	// O-35：LOG_FORMAT=json 时整套日志走统一 JSON schema（本包封装 + logr
	// sink 接管 controller-runtime）；text 模式回落历史行为——zap dev 接管
	// reconciler 日志（不 SetLogger 会被 delegating logger 静默丢弃，2026-09-26
	// 排查 ensureRunRBAC 卡点时实测：错误完全不可见）。
	logging.Init()
	if !logging.SetControllerLogger() {
		// text 模式：zap dev 接管 reconciler 日志（不 SetLogger 会被
		// delegating logger 静默丢弃，2026-09-26 排查 ensureRunRBAC 卡点时
		// 实测：错误完全不可见）。LOG_FILE 落盘时 zap 必须走同一双写 sink，
		// 否则 reconciler 日志绕过文件只进 stderr。
		opts := zap.Options{Development: true}
		if w, ok := logging.ControllerDestWriter(); ok {
			opts.DestWriter = w
		}
		logf.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	}

	scheme := clientgoscheme.Scheme
	utilruntime.Must(sdpv1alpha1.AddToScheme(scheme))

	restCfg, err := ctrl.GetConfig()
	if err != nil {
		log.Fatalf("unable to get kube config: %v", err)
	}

	targetName := mustEnv("TARGET_NAME")

	// 三态鉴权发送侧（STEELMAN-ADR2-LEFTOVERS §7）：持久化 per-target 凭据 >
	// 一次性 enroll token（join-bundle 签发，首拨换取凭据落盘）> legacy 共享
	// token（TARGET_AUTH_TOKEN，dev/存量部署）。三者皆无 => fail-fast，避免
	// 空 bearer 进重连死循环。
	credFile := envOr("SDP_RUNNER_CREDENTIAL_FILE", "/etc/sdp-runner/credential")
	enrollToken := os.Getenv("SDP_ENROLL_TOKEN")
	legacyToken := os.Getenv("TARGET_AUTH_TOKEN")
	if legacyToken == "" && enrollToken == "" {
		if _, err := os.Stat(credFile); err != nil {
			log.Fatalf("runner: no credentials available: set SDP_ENROLL_TOKEN (join bundle), TARGET_AUTH_TOKEN (legacy), or provide a readable %s", credFile)
		}
	}

	// Outbound long connection to the Hub. cmd/runner/main.go is the ONLY
	// place that wires the connector's message handlers. The connector keeps
	// its own reconnect loop entirely independent of the controller-runtime
	// manager: a websocket blip must NEVER trigger a manager rebuild (D-01).
	conn := connector.New(
		mustEnv("HUB_GATEWAY_URL"),
		targetName,
		legacyToken,
	)
	// One-time enroll-token bootstrap: the hub trades the token for a
	// per-target credential returned on the 101 response, persisted at
	// credFile and preferred on every later dial.
	conn.WithEnrollBootstrap(enrollToken, credFile)
	// ADR-0001 bootstrap-on-first-connect: when the deployment carries the
	// target registry attributes, every dial offers them so the Hub can
	// auto-enroll a not-yet-registered target on first connect. Both must be
	// set to take effect; omitting them keeps the strict 404-on-unknown path.
	if vendor, region := os.Getenv("TARGET_VENDOR"), os.Getenv("TARGET_REGION"); vendor != "" && region != "" {
		conn.WithEnrollInfo(vendor, region)
	}
	// Identity frame (RUNNER-REFLUX-SPEC §5): self-report version/platform on
	// every (re)connect so the hub persists targets.agent_version. Version is
	// ldflags-injectable (-X main.runnerVersion=...); default "dev" keeps
	// local builds honest instead of pretending an unknown version.
	conn.WithAgentInfo(sdpv1alpha1.AgentInfoPayload{
		AgentVersion: runnerVersion,
		TargetName:   targetName,
		Capabilities: []string{"exec", "rollout", "logstream"},
	})

	// Typed clientset is needed to stream pod logs (controller-runtime's
	// client can't tail logs) for the B-02 live-log feature. Built once from
	// the shared rest.Config; survives manager rebuilds across retries.
	clientset, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		log.Fatalf("unable to build clientset: %v", err)
	}

	// Install Prometheus collectors (B-09). No-op if the /metrics endpoint
	// isn't scraped; the downgrade flags live in pkg/metrics.
	metrics.Register()

	// §9.5 直连执行（§16.5）：agent op 执行器走与 manager 无关的 in-cluster
	// clientset，在 connector readLoop 之外异步执行 exec op（kubeconfig-access
	// 的 op 用 payload 自带凭据按需建 client）。注册在 startManager 之外 ——
	// 它不依赖 manager，重试重建 manager 无需重新挂接。
	agentOpHandler := &agentops.Handler{
		Clientset:  clientset,
		TargetName: targetName,
		Conn:       conn,
		Image:      envOr("SDP_AGENT_EXEC_IMAGE", agentops.DefaultImage),
		Timeout:    envDurationOr("SDP_AGENT_EXEC_TIMEOUT", agentops.DefaultTimeout),
		// 自升级（INSTALL-UPGRADE-EXECUTOR-DESIGN §4.1）：client-go patch 形态
		// （升级 Job 已退役），chart values 开关 runner.selfUpgrade.enabled 注入
		// 以下 env（SA 需 patch 本 ns deployment）。enabled=false 时 chart 注入
		// SDP_UPGRADE_DISABLED=true，runner 对 upgrade op 显式回 failed 而不是靠
		// in-cluster 兜底。
		SelfNamespace:       os.Getenv("SDP_RUNNER_NAMESPACE"),
		SelfDeployment:      envOr("SDP_RUNNER_DEPLOYMENT", agentops.DefaultSelfDeployment),
		SelfContainer:       envOr("SDP_RUNNER_CONTAINER", agentops.DefaultSelfContainer),
		SelfRunnerImage:     envOr("SDP_RUNNER_IMAGE", agentops.DefaultRunnerImageName),
		SelfUpgradeDisabled: os.Getenv("SDP_UPGRADE_DISABLED") == "true",
	}
	conn.OnMessage(sdpv1alpha1.MessageAgentOp, agentOpHandler.Handle)

	// G-7：job 内使用的默认镜像全部可经 env 覆盖（受限 registry / 私有 mirror
	// 环境下可换用可用镜像源，避免开箱即败）。G-6：consume 需要 hub API 地址与可选 token。
	jobBuilder := &executor.JobBuilder{
		GitImage:      envOr("SDP_JOB_IMAGE_GIT", executor.DefaultGitImage),
		ArtifactImage: envOr("SDP_JOB_IMAGE_ARTIFACT", executor.DefaultArtifactImage),
		HelmImage:     envOr("SDP_JOB_IMAGE_HELM", executor.DefaultHelmImage),
		KubectlImage:  envOr("SDP_JOB_IMAGE_KUBECTL", executor.DefaultKubectlImage),
		HubBaseURL:    envOr("SDP_HUB_BASE_URL", "https://hub.sdp-workflow.svc:8080"),
		HubAPIToken:   os.Getenv("SDP_HUB_API_TOKEN"),
		HubCABundle:   readHubCABundle(os.Getenv("SDP_HUB_CA_FILE")),
		// O-31：任务容器平台默认安全上下文 + 资源兜底。SDP_TASK_HARDEN 默认开，
		// 显式 "false" 回退旧行为；资源默认值未配置的槽位不注入（不归零容器）。
		HardenTaskContainers: envOr("SDP_TASK_HARDEN", "true") == "true",
		DefaultTaskResources: executor.ParseDefaultTaskResources(
			envOr("SDP_TASK_CPU_REQUEST", "100m"),
			envOr("SDP_TASK_MEM_REQUEST", "128Mi"),
			envOr("SDP_TASK_CPU_LIMIT", "2"),
			envOr("SDP_TASK_MEM_LIMIT", "2Gi"),
		),
	}

	// startManager builds a fresh controller-runtime manager, (re)wires the
	// Hub -> Runner message handlers against that manager's client, registers
	// the reconcilers, and blocks in mgr.Start. Each call is identical to
	// first boot, so a retry reuses the exact same informer tolerance that
	// worked on startup (D-01). It returns nil only when ctx is cancelled
	// (clean shutdown); any other error is a (possibly transient) start
	// failure the caller may retry.
	startManager := func(ctx context.Context) error {
		mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
			Scheme: scheme,
			// LeaderElection: true 支持这个组件在同一集群里跑多副本做高可用,
			// controller-runtime 基于 K8s 的 Lease 资源自动选主,不需要额外引入
			// etcd/Redis。
			LeaderElection:   os.Getenv("LEADER_ELECTION") == "true",
			LeaderElectionID: "sdp-runner-leader",
		})
		if err != nil {
			return err
		}

		// Register the Hub -> Runner message handlers against the *current*
		// manager's client. Re-registering overwrites the prior attempt's
		// handlers (keyed by message type, now tied to a stopped manager);
		// the connector's handler map is mutex-guarded, so re-registration
		// races neither readLoop dispatch nor HTTP claim routing.
		applyHandler := &dispatch.ApplyHandler{Client: mgr.GetClient(), TargetName: targetName}
		conn.OnMessage(sdpv1alpha1.MessageApplyPipelineRun, applyHandler.Handle)
		approveHandler := &dispatch.ApproverHandler{Client: mgr.GetClient()}
		conn.OnMessage(sdpv1alpha1.MessageApproveTask, approveHandler.Handle)
		rolloutControlHandler := &dispatch.RolloutControlHandler{Client: mgr.GetClient()}
		conn.OnMessage(sdpv1alpha1.MessageRolloutControl, rolloutControlHandler.Handle)
		rerunHandler := &dispatch.RerunHandler{Client: mgr.GetClient()}
		conn.OnMessage(sdpv1alpha1.MessageRerunTask, rerunHandler.Handle)
		cancelHandler := &dispatch.CancelHandler{Client: mgr.GetClient()}
		conn.OnMessage(sdpv1alpha1.MessageCancelPipelineRun, cancelHandler.Handle)

		// C-05: on every (re)connection, re-assert local state with the Hub so
		// in-flight work isn't silently lost. The hub runs DrainTarget on
		// connect; this is the Runner counterpart. Re-registered each attempt
		// so it always captures the live manager's client.
		conn.OnConnect(func() {
			metrics.IncReconnect()
			if err := controller.ResyncAll(context.Background(), mgr.GetClient(), conn, targetName); err != nil {
				log.Printf("runner: resync after reconnect failed: %v", err)
			}
			// 首连即时 claim（§2.6）：agent op 不再走 hub 重连直推，重连期间
			// 入队的 exec/upgrade 靠这轮 claim 立即领取，不等下一个轮询周期。
			if n, err := conn.ClaimOnce(context.Background()); err != nil {
				log.Printf("runner: claim after reconnect failed: %v", err)
			} else if n > 0 {
				log.Printf("runner: claimed %d job(s) after reconnect", n)
			}
		})

		if err := (&controller.PipelineRunReconciler{
			Client:     mgr.GetClient(),
			Conn:       conn,
			TargetName: targetName,
		}).SetupWithManager(mgr); err != nil {
			return err
		}
		if err := (&controller.TaskRunReconciler{
			Client:     mgr.GetClient(),
			JobBuilder: jobBuilder,
			Conn:       conn,
			Clientset:  clientset,
			TargetName: targetName,
		}).SetupWithManager(mgr); err != nil {
			return err
		}
		if err := (&controller.RolloutReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
			return err
		}

		return mgr.Start(ctx)
	}

	ctx := ctrl.SetupSignalHandler()

	// The connector's outbound long connection runs for the whole process
	// lifetime, reconnecting on its own backoff. It is intentionally NOT
	// restarted when the manager fails (D-01).
	go conn.Run(ctx)

	// HTTP pull-claim 轮询（coordination-design §2.6 目标态）：claim 现在是
	// 权威投递轨（job 载荷经 HTTP 从共享库直取，占坑原子完成）——WS 只发
	// 轻量"有活"通知。SDP_CLAIM_INTERVAL=0 关闭轮询兜底（不建议）。
	go conn.RunClaimPoller(ctx, envDurationOr("SDP_CLAIM_INTERVAL", 30*time.Second))

	// WS "work is waiting" 通知帧：收到即触发一轮即时 claim，通知→执行延迟
	// 从轮询周期量级降到毫秒级；帧丢失无害（轮询兜底）。
	conn.OnMessage(sdpv1alpha1.MessageNotifyJobs, conn.NotifyJobsHandler())

	log.Printf("runner for target %q starting", targetName)

	// D-01: resilient manager start. A transient cache-sync timeout (e.g.
	// during a hub rollout) retries with exponential backoff instead of
	// fatal-exiting into a CrashLoop. The connector keeps serving the whole
	// time. Clean shutdown happens only on ctx cancellation.
	// Graceful shutdown (runner/features/graceful-shutdown.md): every clean
	// exit path waits (bounded) for the in-flight agent ops to finish their
	// terminal reports before the process dies; the WS closes cleanly via
	// the connector's ctx.Done branch. Bounded at 20s so the process always
	// exits inside the chart's 30s terminationGracePeriodSeconds.
	const graceWindow = 20 * time.Second
	backoff := time.Second
	for attempt := 1; ; attempt++ {
		if err := startManager(ctx); err != nil {
			if ctx.Err() != nil {
				log.Printf("runner: manager stopped: %v", err)
				agentOpHandler.Shutdown(graceWindow)
				return
			}
			if attempt >= maxManagerStartAttempts {
				log.Fatalf("runner: manager failed to start after %d attempts: %v", attempt, err)
			}
			log.Printf("runner: manager start attempt %d failed (retrying in %s): %v", attempt, backoff, err)
			select {
			case <-ctx.Done():
				agentOpHandler.Shutdown(graceWindow)
				return
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}
		// startManager returned nil → ctx cancelled → clean shutdown.
		agentOpHandler.Shutdown(graceWindow)
		return
	}
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("missing required env var %s", key)
	}
	return v
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// readHubCABundle reads the hub TLS CA (PEM) from caPath for propagation into
// job pods (ConfigMap sync + SSL_CERT_FILE). Empty path or unreadable file
// returns "" — job pods then skip the mount and trust the system pool (real-PKI).
func readHubCABundle(caPath string) string {
	if caPath == "" {
		return ""
	}
	b, err := os.ReadFile(caPath)
	if err != nil {
		return ""
	}
	return string(b)
}

func envDurationOr(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
		log.Printf("runner: bad %s %q — using default %s", key, v, fallback)
	}
	return fallback
}
