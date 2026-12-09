package logging

import (
	"encoding/json"
	"flag"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	"k8s.io/klog/v2"
)

// O-35：三种日志来源（公开 API / stdlib log / logr sink）在 JSON 模式下
// 必须产出同一 schema：time/level/component(/scope)/msg。
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	old := os.Stderr
	os.Stderr = w
	fn()
	w.Close()
	os.Stderr = old
	buf := make([]byte, 4096)
	n, _ := r.Read(buf)
	return string(buf[:n])
}

func mustRecord(t *testing.T, line string) map[string]any {
	t.Helper()
	var rec map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &rec); err != nil {
		t.Fatalf("not a JSON line: %q (%v)", line, err)
	}
	for _, k := range []string{"time", "level", "component", "msg"} {
		if _, ok := rec[k]; !ok {
			t.Fatalf("record missing %q: %v", k, rec)
		}
	}
	if rec["component"] != "runner" {
		t.Fatalf("component must be runner: %v", rec)
	}
	return rec
}

func TestJSONMode_PublicAPI(t *testing.T) {
	t.Setenv("LOG_FORMAT", "json")
	out := captureStderr(t, func() { Infof("hello %s", "world") })
	rec := mustRecord(t, out)
	if rec["level"] != "info" || rec["msg"] != "hello world" {
		t.Fatalf("unexpected record: %v", rec)
	}
	if rec["scope"] == "" || !strings.Contains(rec["scope"].(string), "logging_test.go") {
		t.Fatalf("public API scope must carry caller file: %v", rec)
	}
}

func TestJSONMode_StdlibRedirect(t *testing.T) {
	t.Setenv("LOG_FORMAT", "json")
	out := captureStderr(t, func() {
		AdoptStdlibLog()
		log.Printf("legacy path %d", 42)
	})
	rec := mustRecord(t, out)
	if rec["msg"] != "legacy path 42" {
		t.Fatalf("unexpected record: %v", rec)
	}
}

func TestJSONMode_LogrSink(t *testing.T) {
	t.Setenv("LOG_FORMAT", "json")
	out := captureStderr(t, func() {
		SetControllerLogger()
		// 直接经 logr 接口打一条，模拟 controller-runtime reconciler 日志。
		ctrlLog := logr.New(&jsonSink{})
		ctrlLog.Info("reconcile done", "taskRun", "tr-1")
	})
	rec := mustRecord(t, out)
	if rec["msg"] != "reconcile done" || rec["taskRun"] != "tr-1" {
		t.Fatalf("unexpected record: %v", rec)
	}
}

func TestTextMode_Unchanged(t *testing.T) {
	t.Setenv("LOG_FORMAT", "")
	out := captureStderr(t, func() { Infof("plain %s", "text") })
	if strings.HasPrefix(strings.TrimSpace(out), "{") {
		t.Fatalf("text mode must not emit JSON, got %q", out)
	}
}

func TestJSONMode_KlogInternalPath(t *testing.T) {
	t.Setenv("LOG_FORMAT", "json")
	out := captureStderr(t, func() {
		klog.SetOutput(&jsonLineWriter{out: os.Stderr, component: "runner"})
		// 复刻 Init 的 JSON 语义：klog 默认 oneOutput=false 会对 Warning 走
		// fallthrough 重复写 file[Warning]+file[Info]（同 writer 两行）。
		{
			fs := flag.NewFlagSet("klog", flag.ContinueOnError)
			klog.InitFlags(fs)
			_ = fs.Set("one_output", "true")
		}
		klog.LogToStderr(false)
		klog.Warning("internal path")
	})
	rec := mustRecord(t, out)
	if rec["level"] != "warn" || rec["msg"] != "internal path" {
		t.Fatalf("unexpected record: %v", rec)
	}
}

// LOG_FILE：stderr（kubectl logs 采集）与文件（运维 exec 侧）双写都拿到
// 同一条 JSON 记录；目录不存在时自动创建。
func TestLogFile_DualWrite(t *testing.T) {
	t.Setenv("LOG_FORMAT", "json")
	dir := t.TempDir()
	file := filepath.Join(dir, "nested", "runner.log")
	t.Setenv("LOG_FILE", file)

	Init()
	AdoptStdlibLog()
	out := captureStderr(t, func() { Infof("dual write %d", 7) })
	rec := mustRecord(t, out)
	if rec["msg"] != "dual write 7" {
		t.Fatalf("stderr side missing record: %v", rec)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("log file not written: %v", err)
	}
	var fileRec map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(data))), &fileRec); err != nil {
		t.Fatalf("file content not a JSON line: %q (%v)", data, err)
	}
	if fileRec["msg"] != "dual write 7" || fileRec["component"] != "runner" {
		t.Fatalf("unexpected file record: %v", fileRec)
	}
}
