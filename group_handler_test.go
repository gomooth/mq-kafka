package kafka

import (
	"github.com/gomooth/mq/logutil"

	"bytes"
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// fakeSession 最小 sarama.ConsumerGroupSession：Context 与 MarkMessage 落点，
// 其余嵌入接口零值（测试路径不触达）。
type fakeSession struct {
	sarama.ConsumerGroupSession
	ctx    context.Context
	mu     sync.Mutex
	marked []*sarama.ConsumerMessage
}

func (s *fakeSession) Context() context.Context { return s.ctx }

func (s *fakeSession) MarkMessage(msg *sarama.ConsumerMessage, _ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marked = append(s.marked, msg)
}

func (s *fakeSession) markedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.marked)
}

// fakeClaim 最小 sarama.ConsumerGroupClaim：仅 Messages 通道。
type fakeClaim struct {
	sarama.ConsumerGroupClaim
	msgs chan *sarama.ConsumerMessage
}

func (c *fakeClaim) Messages() <-chan *sarama.ConsumerMessage { return c.msgs }

func setupKafkaSpanRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithTracerProvider(tp)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })

	return recorder
}

func TestConsumeClaim_HandlerPanicSwallowed(t *testing.T) {
	orig := panicBackoff
	panicBackoff = 50 * time.Millisecond
	t.Cleanup(func() { panicBackoff = orig })

	// panic 日志经 logutil.ShouldEmit 限频（同键步长 256）——不复位则
	// count=2 第二迭代日志被限、断言空 buf（复跑幂等钩子先例）
	logutil.ResetEmitForTest()

	recorder := setupKafkaSpanRecorder(t)

	var calls atomic.Int32
	var firstAt, secondAt atomic.Int64 // unixnano 记录两次调用时刻
	var buf bytes.Buffer

	gh := newGroupHandler("test-group", &groupHandlerConf{
		Logger:    slog.New(slog.NewTextHandler(&buf, nil)),
		MaxRetry:  0,
		Handler: types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			n := calls.Add(1)
			if n == 1 {
				firstAt.Store(time.Now().UnixNano())
				panic("handler panic")
			}
			secondAt.Store(time.Now().UnixNano())
			return nil
		}),
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &fakeSession{ctx: ctx}
	claim := &fakeClaim{msgs: make(chan *sarama.ConsumerMessage, 8)}

	claim.msgs <- &sarama.ConsumerMessage{Topic: "panic-topic", Partition: 0, Offset: 1, Value: []byte("m1")}
	claim.msgs <- &sarama.ConsumerMessage{Topic: "panic-topic", Partition: 0, Offset: 2, Value: []byte("m2")}
	close(claim.msgs)

	// 同步执行：消息耗尽（chan 关闭）后 ConsumeClaim 自然返回——若 panic
	// 上抛未被就地消化，测试进程在此崩溃
	err := gh.ConsumeClaim(session, claim)
	require.NoError(t, err)

	assert.Equal(t, int32(2), calls.Load(), "panic 就地消化后循环应继续消费次条")
	// 提交语义：panic 的首条不 Mark（分区重投）、成功的次条由 sync 策略正常提交
	require.Equal(t, 1, session.markedCount(), "仅成功的消息被提交")
	assert.Equal(t, int64(2), session.marked[0].Offset, "被提交的应是次条（首条留待重投）")

	// 退避断言：第二次处理应在退避之后
	gap := time.Duration(secondAt.Load() - firstAt.Load())
	assert.GreaterOrEqual(t, gap, 50*time.Millisecond, "panic 后应有最小退避再继续")

	// 两条消息同名 span：断言存在 Error 状态的那条（panic 消息的 span）
	var panicSpan sdktrace.ReadOnlySpan
	for _, s := range recorder.Ended() {
		if s.Name() == "panic-topic consume" && s.Status().Code == codes.Error {
			panicSpan = s
		}
	}
	require.NotNil(t, panicSpan, "panic 消息的 span 应存在且状态为 Error")
	assert.NotEmpty(t, panicSpan.Events(), "panic 应经 RecordError 落 error 事件")

	assert.Contains(t, buf.String(), "kafka consume handler panic", "应落 panic 日志")
	assert.Contains(t, buf.String(), "stack", "panic 日志应含堆栈")
}

func TestConsumeClaim_PanicBackoffInterruptibleOnShutdown(t *testing.T) {
	orig := panicBackoff
	panicBackoff = 10 * time.Second // 退避拉长：可中断性才有区分度
	t.Cleanup(func() { panicBackoff = orig })

	_ = setupKafkaSpanRecorder(t)

	var calls atomic.Int32
	gh := newGroupHandler("test-group", &groupHandlerConf{
		Logger:   slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		MaxRetry: 0,
		Handler: types.FuncHandler(func(context.Context, types.Message) error {
			calls.Add(1)
			panic("handler panic")
		}),
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &fakeSession{ctx: ctx}
	claim := &fakeClaim{msgs: make(chan *sarama.ConsumerMessage, 8)}

	claim.msgs <- &sarama.ConsumerMessage{Topic: "panic-topic", Partition: 0, Offset: 1, Value: []byte("m1")}
	close(claim.msgs)

	// 处理前停机：消息 panic 后进入退避，ctx 已取消应即时退出
	//（原 time.Sleep 形态会硬睡满 panicBackoff = 10s）
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	require.NotPanics(t, func() {
		_ = gh.ConsumeClaim(session, claim)
	})
	assert.Less(t, time.Since(start), 3*time.Second, "停机后退避应被 ctx 即时打断（不硬睡 10s）")
	assert.Equal(t, int32(1), calls.Load())
}
