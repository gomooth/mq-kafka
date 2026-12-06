package internal

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
)

func TestInitSaramaLogger_SetsGlobalLogger(t *testing.T) {
	// 复跑复位：InitSaramaLogger 是 Once 单发 + sarama.Logger 包级全局——
	// 不复位则 count=2 第二迭代注入被 Once 拒、输出仍写首轮 buf（假红，
	// 复跑幂等钩子先例 logutil.ResetEmitForTest）
	ResetSaramaLoggerForTest()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	InitSaramaLogger(logger)

	// 通过 sarama.Logger 接口写入
	sarama.Logger.Println("test-message")

	if !strings.Contains(buf.String(), "test-message") {
		t.Errorf("expected sarama log to contain 'test-message', got: %s", buf.String())
	}
	if !strings.Contains(buf.String(), "component=kafka") {
		t.Errorf("expected sarama log to contain 'component=kafka', got: %s", buf.String())
	}
}

func TestSaramaLogAdapter_Print(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	adapter := &saramaLogAdapter{l: logger}

	assert.NotPanics(t, func() {
		adapter.Print("hello", "world")
	}, "Print should not panic")
	assert.Contains(t, buf.String(), "hello", "Print output should contain message")
}

func TestSaramaLogAdapter_Printf(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	adapter := &saramaLogAdapter{l: logger}

	assert.NotPanics(t, func() {
		adapter.Printf("value=%d", 42)
	}, "Printf should not panic")
	assert.Contains(t, buf.String(), "value=42", "Printf output should contain formatted message")
}

func TestSaramaLogAdapter_Println(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	adapter := &saramaLogAdapter{l: logger}

	assert.NotPanics(t, func() {
		adapter.Println("line1", "line2")
	}, "Println should not panic")
	assert.Contains(t, buf.String(), "line1", "Println output should contain message")
}
