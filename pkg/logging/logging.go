// Package logging 是 runner 侧统一日志封装（O-35）：与 hub
// internal/common/logger 保持同一 JSON schema——单行
// {"time","level","component","scope","msg"}，component=runner。
//
// 双模式：
//   - LOG_FORMAT=json：Infof/Warnf/Errorf/Fatalf 直接写 JSON 行；SetControllerLogger
//     把 controller-runtime 的 logr 日志接进同一 schema。
//   - text（缺省）：全部走 klog 文本（与历史行为一致，增量可逆）。
//
// 环境变量与 hub 相同：LOG_FORMAT（text|json）、LOG_LEVEL（error|warn|info|debug）。
// LOG_FILE 落盘（运维 exec 侧补充通道，SDP 部署默认 /var/log/sdp/runner.log）：
// lumberjack 轮转（50MB×20×28d 压缩，与 hub 同参）+ stderr 双写——kubectl logs
// 与部署链日志探针以 stdout 采集为准。目录不存在时自动创建；创建失败仅告警、
// 回退纯 stderr 不阻断启动。
// trace_id 为预留字段：运行级关联 ID 无统一注入点，缺省不输出。
package logging

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"gopkg.in/natefinch/lumberjack.v2"
	"k8s.io/klog/v2"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

// sink 是文件模式（LOG_FILE）时的输出目标；nil = 缺省 stderr。缺省态刻意
// 不静态捕获 os.Stderr（直写点经 effectiveSink 每次现读），测试替换
// os.Stderr 才能生效。
var sink io.Writer

func effectiveSink() io.Writer {
	if sink != nil {
		return sink
	}
	return os.Stderr
}

// stderrWriter 每次写入时现读 os.Stderr——静态捕获会绑死进程启动时的
// stderr，测试替换 os.Stderr 变量即失效。
type stderrWriter struct{}

func (stderrWriter) Write(p []byte) (int, error) { return os.Stderr.Write(p) }

// Init wires the logging mode. Call once at process start, before any log
// line is emitted and before SetControllerLogger.
func Init() {
	fs := flag.NewFlagSet("klog", flag.ContinueOnError)
	klog.InitFlags(fs)
	if lvl := os.Getenv("LOG_LEVEL"); lvl != "" {
		_ = fs.Set("v", levelToV(lvl))
	}
	prepareSink()
	if jsonEnabled() {
		// JSON 模式：未迁移路径（启动期 klog 直写）也统一行格式；
		// Infof 等公开 API 则直接产出 JSON 记录。
		// SetOutput 只换 output 目标，toStderr 仍 true 会绕过 writer 直写
		// stderr——必须同时 LogToStderr(false) 才真正走 JSON 包装器。
		// one_output=false（klog 默认）会让 Warning/Error 经 fallthrough 依次
		// 写 file[当前档] 与 file[Info]——两个都是同一 writer，每条日志重复
		// 两行；one_output=true 恢复单投递。
		_ = fs.Set("one_output", "true")
		klog.SetOutput(&jsonLineWriter{out: effectiveSink(), component: "runner"})
		klog.LogToStderr(false)
		AdoptStdlibLog()
	} else if sink != nil {
		// text 模式 + LOG_FILE：runner 的日志主体在 text 模式走 zap
		// （controller-runtime，见 main.go）与 stdlib log，都不经 klog——
		// 这里只接管 klog 调用点；zap 经 ControllerDestWriter、stdlib 经
		// AdoptStdlibLog 的 text 分支接入同一双写 sink。
		_ = fs.Set("one_output", "true")
		klog.SetOutput(sink)
		klog.LogToStderr(false)
		AdoptStdlibLog()
	}
}

// prepareSink installs the stderr+lumberjack dual writer when LOG_FILE is
// set. Failure to create the directory only warns — logging stays on stderr.
func prepareSink() {
	lf := os.Getenv("LOG_FILE")
	if lf == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(lf), 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "logging: mkdir %s failed: %v — logs stay on stderr only\n", filepath.Dir(lf), err)
		return
	}
	sink = io.MultiWriter(stderrWriter{}, &lumberjack.Logger{
		Filename:   lf,
		MaxSize:    50, // MB per file
		MaxBackups: 20,
		MaxAge:     28, // days
		Compress:   true,
	})
}

// AdoptStdlibLog redirects the stdlib default logger (log.Printf/Fatalf
// call sites scattered across connector/agentops/dispatch) through the same
// JSON schema writer. One redirect covers every call site with zero churn —
// the alternative, per-site conversion to logging.Infof, is a mechanical
// 40-site change whose only benefit is non-empty scope. SetFlags(0) strips
// stdlib's own timestamp prefix so it doesn't leak into the msg field
// （时间统一由 schema 的 time 字段承载）. Stdlib lines carry no klog header,
// so scope degrades to ""（schema 字段恒在）.
func AdoptStdlibLog() {
	if jsonEnabled() {
		log.SetFlags(0)
		log.SetOutput(&jsonLineWriter{out: effectiveSink(), component: "runner"})
		return
	}
	if sink != nil {
		// text + LOG_FILE：stdlib 原样行双写（保留自带时间戳，不改行格式）。
		log.SetOutput(sink)
	}
}

// ControllerDestWriter reports the destination controller-runtime's zap
// logger should write to in text mode. zap's default is stderr-only; when
// LOG_FILE is set it must dual-write to the same sink as everything else
// (stderr + rotated file), otherwise reconciler logs never reach the file.
func ControllerDestWriter() (io.Writer, bool) {
	if sink != nil {
		return sink, true
	}
	return nil, false
}

func jsonEnabled() bool { return strings.EqualFold(os.Getenv("LOG_FORMAT"), "json") }

func levelToV(level string) string {
	switch level {
	case "debug", "info":
		return "4"
	case "warn", "warning":
		return "2"
	case "error":
		return "1"
	default:
		return "0"
	}
}

// Infof logs a formatted info line (JSON schema when LOG_FORMAT=json).
func Infof(format string, args ...any) {
	if jsonEnabled() {
		emit("info", format, args...)
		return
	}
	klog.Infof(format, args...)
}

// Warnf logs a formatted warning line.
func Warnf(format string, args ...any) {
	if jsonEnabled() {
		emit("warn", format, args...)
		return
	}
	klog.Warningf(format, args...)
}

// Errorf logs a formatted error line.
func Errorf(format string, args ...any) {
	if jsonEnabled() {
		emit("error", format, args...)
		return
	}
	klog.Errorf(format, args...)
}

// Fatalf logs at error level and exits the process.
func Fatalf(format string, args ...any) {
	if jsonEnabled() {
		emit("error", format, args...)
	}
	klog.Fatalf(format, args...)
}

// Flush flushes buffered log lines. Call before process exit.
func Flush() { klog.Flush() }

func emit(level, format string, args ...any) {
	_, file, _, ok := runtime.Caller(3)
	scope := ""
	if ok {
		if i := strings.LastIndexByte(file, '/'); i >= 0 {
			scope = file[i+1:]
		}
	}
	rec := map[string]string{
		"time":      time.Now().UTC().Format(time.RFC3339),
		"level":     level,
		"component": "runner",
		"scope":     scope,
		"msg":       fmt.Sprintf(format, args...),
	}
	b, err := json.Marshal(rec)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Sprintf(format, args...))
		return
	}
	_, _ = effectiveSink().Write(append(b, '\n'))
}

// jsonLineWriter rewrites klog text lines into the unified JSON schema —
// same shape as hub's internal/common/logger (kept local to avoid a
// cross-module dependency).
type jsonLineWriter struct {
	out       writer
	component string
}

type writer interface{ Write(p []byte) (int, error) }

func (w *jsonLineWriter) Write(p []byte) (int, error) {
	rec := renderRecord(w.component, p)
	b, err := json.Marshal(rec)
	if err != nil {
		return w.out.Write(p)
	}
	if _, err := w.out.Write(append(b, '\n')); err != nil {
		return 0, err
	}
	return len(p), nil
}

func renderRecord(component string, line []byte) map[string]string {
	text := strings.TrimSpace(string(line))
	level := "info"
	if len(text) >= 1 {
		switch text[0] {
		case 'I':
			level = "info"
		case 'W':
			level = "warn"
		case 'E', 'F':
			level = "error"
		}
	}
	msg, scope := splitKlogLine(text)
	return map[string]string{
		"time":      time.Now().UTC().Format(time.RFC3339),
		"level":     level,
		"component": component,
		"scope":     scope,
		"msg":       msg,
	}
}

func splitKlogLine(text string) (msg, scope string) {
	idx := strings.Index(text, "] ")
	if idx < 0 {
		return text, ""
	}
	header := text[:idx]
	rest := text[idx+2:]
	if sp := strings.LastIndex(header, " "); sp >= 0 {
		scope = strings.TrimSuffix(header[sp+1:], "]")
	}
	return rest, scope
}

// ---- logr sink（controller-runtime 注入点） ----

// SetControllerLogger routes controller-runtime's logr-based logging through
// the unified JSON schema when LOG_FORMAT=json and reports whether it took
// over; text mode returns false so the caller keeps controller-runtime's
// existing zap setup (增量可逆).
func SetControllerLogger() bool {
	if !jsonEnabled() {
		return false
	}
	ctrllog.SetLogger(logr.New(&jsonSink{}))
	return true
}

type jsonSink struct {
	name  string
	kvals []any
}

func (s *jsonSink) Init(logr.RuntimeInfo)             {}
func (s *jsonSink) Enabled(int) bool                  { return true }
func (s *jsonSink) WithName(name string) logr.LogSink { c := *s; c.name = name; return &c }

func (s *jsonSink) WithValues(kv ...any) logr.LogSink {
	c := *s
	c.kvals = append(append([]any{}, s.kvals...), kv...)
	return &c
}

func (s *jsonSink) Info(level int, msg string, kv ...any) {
	s.emit("info", msg, "", kv)
}

func (s *jsonSink) Error(err error, msg string, kv ...any) {
	s.emit("error", msg, errText(err), kv)
}

func (s *jsonSink) emit(level, msg, errStr string, kv []any) {
	rec := map[string]any{
		"time":      time.Now().UTC().Format(time.RFC3339),
		"level":     level,
		"component": "runner",
		"msg":       msg,
	}
	if s.name != "" {
		rec["logger"] = s.name
	}
	if errStr != "" {
		rec["error"] = errStr
	}
	all := append(append([]any{}, s.kvals...), kv...)
	for i := 0; i+1 < len(all); i += 2 {
		if k, ok := all[i].(string); ok {
			rec[k] = all[i+1]
		}
	}
	b, _ := json.Marshal(rec)
	_, _ = effectiveSink().Write(append(b, '\n'))
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
