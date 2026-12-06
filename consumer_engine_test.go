package kafka

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/gomooth/mq/engine"
	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConsumerEngine_RegisterWithGroup(t *testing.T) {
	// Test Register with WithGroup option - validates the full Register path
	// including ApplyRegisterOptions and createRegistration
	c := NewConsumer(WithBrokers([]string{"127.0.0.1:59999"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithConsumerSaramaConfig(sarama.NewConfig()),
	).(*consumerEngine)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })

	// Register with WithGroup - this will fail because no broker, but tests the code path
	err := c.Register("topic1", handler, types.WithGroup("my-group"))
	// The error should come from createRegistration (broker connection failure)
	assert.Error(t, err)
}

func TestConsumerEngine_RegisterWithExtraTopics(t *testing.T) {
	c := NewConsumer(WithBrokers([]string{"127.0.0.1:59999"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithConsumerSaramaConfig(sarama.NewConfig()),
	).(*consumerEngine)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })

	// Register with WithGroup and WithExtraTopics
	err := c.Register("topic1", handler,
		types.WithGroup("my-group"),
		types.WithExtraTopics("topic2", "topic3"),
	)
	// Will fail because no broker available
	assert.Error(t, err)
}

func TestConsumerEngine_RegisterEmptyTopic(t *testing.T) {
	c := NewConsumer(WithBrokers([]string{"localhost:9092"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithConsumerSaramaConfig(sarama.NewConfig()),
	).(*consumerEngine)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })

	// Register with empty extra topic should fail
	err := c.Register("topic1", handler,
		types.WithGroup("my-group"),
		types.WithExtraTopics(""), // empty topic
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "topic must not be empty")
}

func TestConsumerEngine_RegisterWithCustomSaramaConfig(t *testing.T) {
	// When engine has a custom saramaConfig, Register should use it
	saramaCfg := sarama.NewConfig()
	c := NewConsumer(WithBrokers([]string{"127.0.0.1:59999"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithConsumerSaramaConfig(saramaCfg),
	).(*consumerEngine)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })

	err := c.Register("topic1", handler, types.WithGroup("my-group"))
	// Will fail due to no broker, but saramaConfig path is exercised
	assert.Error(t, err)
}

func TestConsumerEngine_RegisterWithDefaultTimeout(t *testing.T) {
	// When no custom saramaConfig and no timeout, should use default 5s timeout
	c := NewConsumer(WithBrokers([]string{"127.0.0.1:59999"}),
		WithConsumerLogger(newTestSlogLogger()),
	).(*consumerEngine)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })

	err := c.Register("topic1", handler, types.WithGroup("my-group"))
	assert.Error(t, err)
}

func TestConsumerEngine_StartShutdownLifecycle(t *testing.T) {
	c := NewConsumer(WithBrokers([]string{"localhost:9092"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithMaxRetry(0),
	).(*consumerEngine)

	// Add a mock registration manually to bypass broker connection
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	gh := newGroupHandler("test-group", &groupHandlerConf{
		Handler:  handler,
		MaxRetry: 0,
	})

	c.regMu.Lock()
	c.registrations = append(c.registrations, consumerRegistration{
		group:   "test-group",
		topics:  []string{"test-topic"},
		handler: gh,
		cg:      nil, // no real consumer group client
	})
	c.regMu.Unlock()

	// Start should succeed (CAS idle->running)
	err := c.Start(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int32(engine.Running), c.State.Load())

	// Shutdown should work
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	err = c.Shutdown(shutdownCtx)
	assert.NoError(t, err)
	assert.Equal(t, int32(engine.Closed), c.State.Load())
}

func TestConsumerEngine_ShutdownWithCancelFunc(t *testing.T) {
	c := NewConsumer(WithBrokers([]string{"localhost:9092"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithMaxRetry(0),
	).(*consumerEngine)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	gh := newGroupHandler("test-group", &groupHandlerConf{
		Handler:  handler,
		MaxRetry: 0,
	})

	c.regMu.Lock()
	c.registrations = append(c.registrations, consumerRegistration{
		group:   "test-group",
		topics:  []string{"test-topic"},
		handler: gh,
		cg:      nil,
	})
	c.regMu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())

	err := c.Start(ctx)
	require.NoError(t, err)
	assert.NotNil(t, c.CancelFunc)

	// Now shutdown
	err = c.Shutdown(context.Background())
	assert.NoError(t, err)
	cancel() // clean up our context
}

func TestConsumerEngine_HandleContextCancel(t *testing.T) {
	// Test the handle loop exits when state is not Running
	c := NewConsumer(WithBrokers([]string{"localhost:9092"}),
		WithConsumerLogger(newTestSlogLogger()),
	).(*consumerEngine)

	// Set state to Idle so the handle loop should exit immediately
	c.State.Store(engine.Idle)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	gh := newGroupHandler("test-group", &groupHandlerConf{
		Handler:  handler,
		MaxRetry: 0,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// handle should return immediately since state is not Running
	done := make(chan struct{})
	go func() {
		c.handle(ctx, nil, []string{"test"}, gh)
		close(done)
	}()

	select {
	case <-done:
		// OK - handle exited
	case <-time.After(2 * time.Second):
		t.Fatal("handle did not exit when state is not Running")
	}
}

func TestConsumerEngine_createRegistrationWithGroupFailedHandler(t *testing.T) {
	// Test that createRegistration picks up group-level failed handler
	c := NewConsumer(WithBrokers([]string{"localhost:9092"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithConsumeGroupFailedHandler("my-group", func(ctx context.Context, msg types.Message, err error) {}),
	).(*consumerEngine)

	// The groupFailedHandlers map should be set
	require.NotNil(t, c.config.groupFailedHandlers)
	assert.Contains(t, c.config.groupFailedHandlers, "my-group")
}

func TestConsumerEngine_CountAfterRegistrations(t *testing.T) {
	c := NewConsumer(WithBrokers([]string{"localhost:9092"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithMaxRetry(0),
	).(*consumerEngine)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	gh := newGroupHandler("test-group", &groupHandlerConf{
		Handler:  handler,
		MaxRetry: 0,
	})

	c.regMu.Lock()
	c.registrations = append(c.registrations, consumerRegistration{
		group:   "test-group",
		topics:  []string{"test-topic"},
		handler: gh,
		cg:      nil,
	})
	c.regMu.Unlock()

	assert.Equal(t, uint(1), c.Count())
}

func TestConsumerEngine_ShutdownCtxTimeout(t *testing.T) {
	// Test that Shutdown respects the context timeout
	c := NewConsumer(WithBrokers([]string{"localhost:9092"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithMaxRetry(0),
	).(*consumerEngine)

	c.State.Store(engine.Running)
	_, cancel := context.WithCancel(context.Background())
	c.CancelFunc = cancel

	// Use a very short timeout context
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer shutdownCancel()
	time.Sleep(time.Millisecond) // ensure deadline is exceeded

	err := c.Shutdown(shutdownCtx)
	assert.NoError(t, err) // Shutdown always returns nil or firstErr from cg.Close
	assert.Equal(t, int32(engine.Closed), c.State.Load())
}

// fakeConsumerGroup sarama.ConsumerGroup 测试替身：Consume 可注入前 N 次
// panic（循环体级——handle 循环内的订阅调用点，非消息级 handler）；非 panic
// 轮进入后阻塞至 ctx 取消并返回 ctx.Err()。纯原子无锁：panic 上抛时不持有
// 任何锁，自愈重启轮复用同一替身不会死锁。
type fakeConsumerGroup struct {
	consumeCalls  atomic.Int32 // 进入阻塞 Consume（非 panic 轮）的次数
	panicConsumeN atomic.Int32 // >0 时前 N 次 Consume panic（循环体 panic 注入，测试专用）
}

func (f *fakeConsumerGroup) Consume(ctx context.Context, topics []string, handler sarama.ConsumerGroupHandler) error {
	// 循环体 panic 注入：检查置于任何状态变更之前——panic 上抛时不持锁
	if n := f.panicConsumeN.Add(-1); n >= 0 {
		panic("fake consumer group panic: loop body injection")
	}
	f.consumeCalls.Add(1)
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeConsumerGroup) Errors() <-chan error { return nil }

func (f *fakeConsumerGroup) Close() error { return nil }

func (f *fakeConsumerGroup) Pause(partitions map[string][]int32)  {}
func (f *fakeConsumerGroup) Resume(partitions map[string][]int32) {}
func (f *fakeConsumerGroup) PauseAll()                            {}
func (f *fakeConsumerGroup) ResumeAll()                           {}

// TestConsumeLoopRestartThenShutdownNoNegativeCounter 消费循环体（订阅路径
// cg.Consume，非消息级 handler）panic 一次 → SafeGoRestart 自愈重启 → 停机 →
// WG.Wait 收尾不崩溃：引擎侧若在 SafeGoRestart 之外手工 WG 计账，与内核计账
// 叠加失衡会使重启轮收尾 Done 比 Add 多 1（内核计账现为全生命期一次 Add/
// Done，历史事故形态为每轮 Add/Done）——
// sync: negative WaitGroup counter 进程级 panic。注入缝 = fake 的 Consume
// 首次调用 panic（handle 循环体内的真实订阅调用点，消息级 handler 不涉及）。
func TestConsumeLoopRestartThenShutdownNoNegativeCounter(t *testing.T) {
	c := NewConsumer(WithBrokers([]string{"localhost:9092"}),
		WithConsumerLogger(newTestSlogLogger()),
		WithMaxRetry(0),
	).(*consumerEngine)

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	gh := newGroupHandler("test-group", &groupHandlerConf{
		Handler:  handler,
		MaxRetry: 0,
	})

	fcg := &fakeConsumerGroup{}
	// 循环体 panic 注入：仅首轮 Consume panic（一轮 panic → 一轮重启）
	fcg.panicConsumeN.Store(1)

	c.regMu.Lock()
	c.registrations = append(c.registrations, consumerRegistration{
		group:   "test-group",
		topics:  []string{"test-topic"},
		handler: gh,
		cg:      fcg,
	})
	c.regMu.Unlock()

	require.NoError(t, c.Start(context.Background()))

	// 等重启轮跑起来：首轮 panic 发生在 Consume 入口，故 consumeCalls≥1 =
	// 自愈重启轮已越过 panic 点完成重订阅、正阻塞在 Consume 内等 ctx 取消
	deadline := time.Now().Add(5 * time.Second)
	for {
		if fcg.consumeCalls.Load() >= 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.GreaterOrEqual(t, fcg.consumeCalls.Load(), int32(1),
		"自愈重启轮应完成重订阅（首轮循环体 panic 后消费不停摆）")

	// Cancel 停机 → WG.Wait 收尾（Shutdown 内先 cancel 再 Wait）：双计账形态下
	// 重启轮收尾的第二次 Done 将计数打成负——此处进程崩溃（negative WaitGroup counter）
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, c.Shutdown(shutdownCtx))
}
