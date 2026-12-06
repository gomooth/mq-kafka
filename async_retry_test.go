package kafka

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/gomooth/framework/retry"
	"github.com/gomooth/framework/telemetry"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestAsyncRetry_SetSessionClearSession(t *testing.T) {
	engine := newTestAsyncRetryEngine(t, 0, 0)
	session := newMockSession()

	engine.SetSession(session)
	time.Sleep(50 * time.Millisecond)

	engine.ClearSession()
	// 不应 panic（修复 P1：context.WithCancel 幂等）
}

func TestAsyncRetry_OnShutdownIdempotent(t *testing.T) {
	engine := newTestAsyncRetryEngine(t, 0, 0)
	session := newMockSession()

	engine.SetSession(session)
	time.Sleep(50 * time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 多次调用 OnShutdown 不应 panic（修复 P1）
	engine.OnShutdown(shutdownCtx)
	engine.OnShutdown(shutdownCtx)
}

func TestAsyncRetry_HandlerTimeout(t *testing.T) {
	var calls atomic.Int32
	slowHandler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		time.Sleep(200 * time.Millisecond)
		return errors.New("slow")
	})

	engine := newTestAsyncRetryEngine(t, 0, 50*time.Millisecond)
	engine.handler = slowHandler
	session := newMockSession()

	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(100 * time.Millisecond)
	if calls.Load() == 0 {
		t.Error("expected handler to be called")
	}

	engine.ClearSession()
}

func TestAsyncRetry_SuccessWithWatermark(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return nil
	})

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(50 * time.Millisecond)
	if calls.Load() != 1 {
		t.Errorf("expected 1 handler call, got %d", calls.Load())
	}

	wm, ok := store.Watermark("test", 0)
	if !ok || wm != 1 {
		t.Errorf("expected watermark 1, got %d, ok=%v", wm, ok)
	}

	engine.ClearSession()
}

func TestAsyncRetry_OnMessageSuccess_NonWatermark(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return nil
	})

	// Use a store that is NOT a WatermarkStore (Redis-style)
	store := &nonWatermarkMockStore{}
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())
	assert.Len(t, session.marks, 1) // non-watermark: MarkMessage called

	engine.ClearSession()
}

func TestAsyncRetry_OnMessageFail_NoRetry(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return errors.New("fail")
	})

	// maxRetry=0 means no retry, fail immediately
	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 0,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())
	// With watermark and exhausted handled, watermarkStrategy.OnExhausted handles commit

	engine.ClearSession()
}

func TestAsyncRetry_OnMessageFail_NoRetry_NonWatermark(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return errors.New("fail")
	})

	store := &nonWatermarkMockStore{}
	engine := newAsyncRetryEngineWithStore("test-group", handler, 0,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())
	// exhausted handled -> MarkMessage
	assert.Len(t, session.marks, 1)

	engine.ClearSession()
}

func TestAsyncRetry_OnMessageFail_WithRetry(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return errors.New("fail")
	})

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())
	// Message should be scheduled for retry (not MarkMessage yet due to watermark)

	engine.ClearSession()
}

func TestAsyncRetry_OnMessageFail_ScheduleError(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return errors.New("fail")
	})

	// Store that fails Schedule
	store := &failScheduleStore{}
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())

	engine.ClearSession()
}

func TestAsyncRetry_OnMessageFail_ScheduleError_WatermarkStore(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return errors.New("fail")
	})

	// MemoryRetryStore with very small queue that will be full
	store := NewMemoryRetryStore(WithMemoryMaxQueueSize(0))
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())

	engine.ClearSession()
}

func TestAsyncRetry_SetFailedHandler(t *testing.T) {
	engine := newTestAsyncRetryEngine(t, 0, 0)
	called := false
	engine.SetFailedHandler(types.FailedHandlerFunc(func(ctx context.Context, msg types.Message, err error) {
		called = true
	}))
	assert.NotNil(t, engine.failedHandler)
	engine.failedHandler(context.Background(), types.NewKafkaMessage("g", "t", nil), nil)
	assert.True(t, called)
}

func TestAsyncRetry_SetDeadLetterHandler(t *testing.T) {
	engine := newTestAsyncRetryEngine(t, 0, 0)
	dl := &testDeadLetterHandler{}
	engine.SetDeadLetterHandler(dl)
	assert.NotNil(t, engine.deadLetter)
}

func TestAsyncRetry_processRetry_Success(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return nil
	})

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	item := &RetryItem{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Attempt: 1,
	}

	engine.processRetry(context.Background(), item)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())

	engine.ClearSession()
}

func TestAsyncRetry_processRetry_Success_NonWatermark(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return nil
	})

	store := &nonWatermarkMockStore{}
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	item := &RetryItem{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Attempt: 1,
	}

	engine.processRetry(context.Background(), item)
	assert.Equal(t, int32(1), calls.Load())
	assert.True(t, store.removeCalled.Load())
}

func TestAsyncRetry_processRetry_RetryableFail(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return errors.New("fail")
	})

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	item := &RetryItem{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Attempt: 1,
	}

	engine.processRetry(context.Background(), item)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())
	// Item should have been rescheduled (attempt incremented)

	engine.ClearSession()
}

func TestAsyncRetry_processRetry_Exhausted(t *testing.T) {
	var calls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		calls.Add(1)
		return errors.New("fail")
	})

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 2,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	item := &RetryItem{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Attempt: 2, // Already at max
	}

	engine.processRetry(context.Background(), item)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())
	// Item should be removed from pending (exhausted handled)

	engine.ClearSession()
}

func TestAsyncRetry_processRetry_Exhausted_WithDeadLetter(t *testing.T) {
	var handlerCalls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		handlerCalls.Add(1)
		return errors.New("fail")
	})

	dl := &testDeadLetterHandler{}

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)
	engine.SetDeadLetterHandler(dl)

	session := newMockSession()
	engine.SetSession(session)

	item := &RetryItem{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Attempt: 1, // max reached
	}

	engine.processRetry(context.Background(), item)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), handlerCalls.Load())
	assert.True(t, dl.called.Load())

	engine.ClearSession()
}

func TestAsyncRetry_processRetry_Exhausted_DeadLetterFail(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("fail")
	})

	dl := &failingDeadLetterHandler{}

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)
	engine.SetDeadLetterHandler(dl)

	session := newMockSession()
	engine.SetSession(session)

	item := &RetryItem{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Attempt: 1,
	}

	engine.processRetry(context.Background(), item)

	time.Sleep(50 * time.Millisecond)
	// Dead letter handler failed -> kernel returns false -> offset not committed

	engine.ClearSession()
}

func TestAsyncRetry_processRetry_RescheduleFail(t *testing.T) {
	var handlerCalls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		handlerCalls.Add(1)
		return errors.New("fail")
	})

	store := &failRescheduleStore{}
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	item := &RetryItem{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Attempt: 1,
	}

	// Should not panic
	engine.processRetry(context.Background(), item)
	assert.Equal(t, int32(1), handlerCalls.Load())
}

func TestAsyncRetry_recoverPending(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	store := &mockStoreWithLoadAll{
		items: []*RetryItem{
			{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"), NextRetryAt: time.Now().Add(-time.Second), ConsumerGroup: "g"},
			{Topic: "test", Partition: 0, Offset: 2, Value: []byte("world"), NextRetryAt: time.Now().Add(10 * time.Second), ConsumerGroup: "g"},
		},
		scheduleErr: nil,
	}

	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	ctx := context.Background()
	engine.recoverPending(ctx)
	// Should schedule the recovered items
	assert.True(t, store.scheduleCalled.Load() > 0)
}

func TestAsyncRetry_recoverPending_LoadAllError(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	store := &mockStoreWithLoadAll{
		loadAllErr: errors.New("redis error"),
	}

	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	ctx := context.Background()
	engine.recoverPending(ctx)
	// Should not panic
}

func TestAsyncRetry_recoverPending_Empty(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	store := &mockStoreWithLoadAll{items: nil}
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	ctx := context.Background()
	engine.recoverPending(ctx)
	// No items to recover, should be fine
}

func TestAsyncRetry_recoverPending_NilStore(t *testing.T) {
	engine := newTestAsyncRetryEngine(t, 0, 0)
	engine.store = nil
	engine.recoverPending(context.Background())
	// Should not panic
}

func TestAsyncRetry_recoverPending_ScheduleError(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	store := &mockStoreWithLoadAll{
		items: []*RetryItem{
			{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"), NextRetryAt: time.Now().Add(-time.Second), ConsumerGroup: "g"},
		},
		scheduleErr: errors.New("schedule failed"),
	}

	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	engine.recoverPending(context.Background())
	// Should not panic even if schedule fails
}

func TestAsyncRetry_getSession(t *testing.T) {
	engine := newTestAsyncRetryEngine(t, 0, 0)

	// No session set
	sess := engine.getSession()
	assert.Nil(t, sess)

	session := newMockSession()
	engine.SetSession(session)
	time.Sleep(50 * time.Millisecond)

	sess = engine.getSession()
	assert.NotNil(t, sess)

	engine.ClearSession()
}

func TestAsyncRetry_saramaHeadersToPublic(t *testing.T) {
	headers := []*sarama.RecordHeader{
		{Key: []byte("k1"), Value: []byte("v1")},
		{Key: []byte("k2"), Value: []byte("v2")},
	}
	result := saramaHeadersToPublic(headers)
	require.Len(t, result, 2)
	assert.Equal(t, "k1", result[0].Key)
	assert.Equal(t, []byte("v1"), result[0].Value)
	assert.Equal(t, "k2", result[1].Key)
	assert.Equal(t, []byte("v2"), result[1].Value)
}

func TestAsyncRetry_saramaHeadersToPublic_Empty(t *testing.T) {
	result := saramaHeadersToPublic(nil)
	assert.Empty(t, result)
}

func TestNewAsyncRetryEngine_DefaultWorkers(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	engine := newAsyncRetryEngine("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 0, // numWorkers=0, should default to NumCPU
		nil, nil,
	)
	require.NotNil(t, engine)
	assert.GreaterOrEqual(t, engine.numWorkers, 1)
}

func TestAsyncRetry_commitWatermark_NilWmStore(t *testing.T) {
	session := newMockSession()

	// commitWatermark is now a standalone function; calling with a
	// WatermarkStore that returns ok=false should not panic.
	wmStore := NewMemoryRetryStore()
	commitWatermark(session, "test", 0, wmStore)
	// No watermark set for this partition, so no MarkOffset call - just verifying no panic
}

func TestAsyncRetry_OnMessageWithHeaders(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Headers: []*sarama.RecordHeader{
			{Key: []byte("trace-id"), Value: []byte("123")},
		},
	}
	engine.OnMessage(context.Background(), session, msg)

	time.Sleep(50 * time.Millisecond)
	// Headers should be captured via saramaHeadersToPublic

	engine.ClearSession()
}

func TestAsyncRetry_OnShutdownWithWatermark(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)
	time.Sleep(50 * time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	engine.OnShutdown(shutdownCtx)
}

func TestAsyncRetry_ClearSession_WithWatermarkReset(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("fail")
	})

	store := NewMemoryRetryStore()
	engine := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	engine.SetSession(session)

	// Send a message that fails (triggers tracking)
	msg := &sarama.ConsumerMessage{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
	}
	engine.OnMessage(context.Background(), session, msg)
	time.Sleep(50 * time.Millisecond)

	// ClearSession should reset partitions
	engine.ClearSession()
}

func TestAsyncRetry_redisPollLoopContextCancel(t *testing.T) {
	// Test that redisPollLoop exits when context is cancelled
	store := &nonWatermarkMockStore{}
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	eng := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	dms := eng.strategy.(*directMarkStrategy)
	go func() {
		dms.redisPollLoop(ctx, eng.processRetry)
		close(done)
	}()

	// Cancel the context
	cancel()

	select {
	case <-done:
		// OK - redisPollLoop exited
	case <-time.After(3 * time.Second):
		t.Fatal("redisPollLoop did not exit after context cancel")
	}
}

func TestAsyncRetry_watermarkWorkerContextCancel(t *testing.T) {
	// Test that watermarkWorker exits when context is cancelled
	store := NewMemoryRetryStore()
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })
	eng := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	ws := eng.strategy.(*watermarkStrategy)
	go func() {
		ws.StartWorkers(ctx, &eng.wg, eng.processRetry)
		close(done)
	}()

	// Cancel the context
	cancel()

	select {
	case <-done:
		// OK - watermarkWorker exited
	case <-time.After(3 * time.Second):
		t.Fatal("watermarkWorker did not exit after context cancel")
	}
}

func TestAsyncRetry_redisPollLoopFetchError(t *testing.T) {
	// Test that redisPollLoop handles Fetch errors gracefully
	store := &fetchErrorStore{}
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })

	var buf bytes.Buffer
	logger := logutil.NewSlogLogger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError})))

	eng := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, logger, nil)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	dms := eng.strategy.(*directMarkStrategy)
	go func() {
		dms.redisPollLoop(ctx, eng.processRetry)
		close(done)
	}()

	// Wait a bit for the poll loop to hit the fetch error
	time.Sleep(500 * time.Millisecond)

	// Cancel to exit
	cancel()

	select {
	case <-done:
		// OK
	case <-time.After(3 * time.Second):
		t.Fatal("redisPollLoop did not exit")
	}

	// Should have logged the fetch error
	assert.Contains(t, buf.String(), "fetch pending retries failed")
}

func TestAsyncRetry_watermarkWorkerWithItem(t *testing.T) {
	// Test that watermarkWorker processes an available item and exits on context cancel
	var handlerCalls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		handlerCalls.Add(1)
		return nil
	})

	store := NewMemoryRetryStore()
	eng := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	session := newMockSession()
	eng.SetSession(session)

	// Schedule a retry item that's already due
	now := time.Now()
	item := &RetryItem{
		Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
		Attempt: 1, NextRetryAt: now.Add(-time.Second), ConsumerGroup: "test-group",
	}
	store.Schedule(context.Background(), item)

	// Wait for the worker to process it
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, int32(1), handlerCalls.Load())

	eng.ClearSession()
}

func TestAsyncRetry_redisPollLoopWithItem(t *testing.T) {
	// Test that redisPollLoop picks up items from a non-watermark store
	var handlerCalls atomic.Int32
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		handlerCalls.Add(1)
		return nil
	})

	// Use a store that returns items on Fetch
	store := &fetchReturnItemStore{
		items: []*RetryItem{
			{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
				Attempt: 1, ConsumerGroup: "test-group"},
		},
	}

	var buf bytes.Buffer
	logger := logutil.NewSlogLogger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))

	eng := newAsyncRetryEngineWithStore("test-group", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, logger, nil)

	// Set session so processRetry can get it
	session := newMockSession()
	eng.SetSession(session)
	// The store is not a WatermarkStore, so strategy should be directMarkStrategy
	_, ok := eng.strategy.(*directMarkStrategy)
	assert.True(t, ok)

	// Wait for the poll loop to pick up the item
	time.Sleep(500 * time.Millisecond)
	assert.Equal(t, int32(1), handlerCalls.Load())

	eng.ClearSession()
}

func TestAsyncRetry_recoverPendingWithLogger(t *testing.T) {
	// Test recoverPending with a logger that logs recovery
	var buf bytes.Buffer
	logger := logutil.NewSlogLogger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error { return nil })

	store := &mockStoreWithLoadAll{
		items: []*RetryItem{
			{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello"),
				NextRetryAt: time.Now().Add(-time.Second), ConsumerGroup: "g"},
		},
	}

	eng := newAsyncRetryEngineWithStore("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, logger, nil)

	eng.recoverPending(context.Background())
	assert.Contains(t, buf.String(), "recovered pending retries")
}

// ==================== Additional Mock Types ====================

// fetchErrorStore always returns error on Fetch
type fetchErrorStore struct{}

func (s *fetchErrorStore) Schedule(_ context.Context, _ *RetryItem) error { return nil }
func (s *fetchErrorStore) Fetch(_ context.Context, _ time.Time, _ int) ([]*RetryItem, error) {
	return nil, errors.New("redis connection error")
}
func (s *fetchErrorStore) Remove(_ context.Context, _ *RetryItem) error        { return nil }
func (s *fetchErrorStore) Reschedule(_ context.Context, _, _ *RetryItem) error { return nil }
func (s *fetchErrorStore) LoadAll(_ context.Context) ([]*RetryItem, error)     { return nil, nil }
func (s *fetchErrorStore) Close() error                                        { return nil }

// fetchReturnItemStore returns items on first Fetch call, then empty
type fetchReturnItemStore struct {
	items        []*RetryItem
	removeCalled atomic.Bool
	fetchCount   atomic.Int32
}

func (s *fetchReturnItemStore) Schedule(_ context.Context, _ *RetryItem) error { return nil }
func (s *fetchReturnItemStore) Fetch(_ context.Context, _ time.Time, _ int) ([]*RetryItem, error) {
	count := s.fetchCount.Add(1)
	if count == 1 && len(s.items) > 0 {
		result := s.items
		s.items = nil
		return result, nil
	}
	return nil, nil
}
func (s *fetchReturnItemStore) Remove(_ context.Context, _ *RetryItem) error {
	s.removeCalled.Store(true)
	return nil
}
func (s *fetchReturnItemStore) Reschedule(_ context.Context, _, _ *RetryItem) error { return nil }
func (s *fetchReturnItemStore) LoadAll(_ context.Context) ([]*RetryItem, error)     { return nil, nil }
func (s *fetchReturnItemStore) Close() error                                        { return nil }

// ==================== Mock 类型 ====================

// nonWatermarkMockStore 实现 RetryStore 但不是 WatermarkStore
type nonWatermarkMockStore struct {
	scheduleCalled atomic.Int32
	removeCalled   atomic.Bool
}

func (s *nonWatermarkMockStore) Schedule(_ context.Context, _ *RetryItem) error {
	s.scheduleCalled.Add(1)
	return nil
}
func (s *nonWatermarkMockStore) Fetch(_ context.Context, _ time.Time, _ int) ([]*RetryItem, error) {
	return nil, nil
}
func (s *nonWatermarkMockStore) Remove(_ context.Context, _ *RetryItem) error {
	s.removeCalled.Store(true)
	return nil
}
func (s *nonWatermarkMockStore) Reschedule(_ context.Context, _, _ *RetryItem) error { return nil }
func (s *nonWatermarkMockStore) LoadAll(_ context.Context) ([]*RetryItem, error)     { return nil, nil }
func (s *nonWatermarkMockStore) Close() error                                        { return nil }

// failScheduleStore always fails Schedule
type failScheduleStore struct{}

func (s *failScheduleStore) Schedule(_ context.Context, _ *RetryItem) error {
	return errors.New("schedule failed")
}
func (s *failScheduleStore) Fetch(_ context.Context, _ time.Time, _ int) ([]*RetryItem, error) {
	return nil, nil
}
func (s *failScheduleStore) Remove(_ context.Context, _ *RetryItem) error        { return nil }
func (s *failScheduleStore) Reschedule(_ context.Context, _, _ *RetryItem) error { return nil }
func (s *failScheduleStore) LoadAll(_ context.Context) ([]*RetryItem, error)     { return nil, nil }
func (s *failScheduleStore) Close() error                                        { return nil }

// failRescheduleStore always fails Reschedule
type failRescheduleStore struct{}

func (s *failRescheduleStore) Schedule(_ context.Context, _ *RetryItem) error { return nil }
func (s *failRescheduleStore) Fetch(_ context.Context, _ time.Time, _ int) ([]*RetryItem, error) {
	return nil, nil
}
func (s *failRescheduleStore) Remove(_ context.Context, _ *RetryItem) error {
	return nil
}
func (s *failRescheduleStore) Reschedule(_ context.Context, _, _ *RetryItem) error {
	return errors.New("reschedule failed")
}
func (s *failRescheduleStore) LoadAll(_ context.Context) ([]*RetryItem, error) { return nil, nil }
func (s *failRescheduleStore) Close() error                                    { return nil }

// mockStoreWithLoadAll 用于测试 recoverPending
type mockStoreWithLoadAll struct {
	items          []*RetryItem
	loadAllErr     error
	scheduleErr    error
	scheduleCalled atomic.Int32
}

func (s *mockStoreWithLoadAll) Schedule(_ context.Context, _ *RetryItem) error {
	s.scheduleCalled.Add(1)
	return s.scheduleErr
}
func (s *mockStoreWithLoadAll) Fetch(_ context.Context, _ time.Time, _ int) ([]*RetryItem, error) {
	return nil, nil
}
func (s *mockStoreWithLoadAll) Remove(_ context.Context, _ *RetryItem) error        { return nil }
func (s *mockStoreWithLoadAll) Reschedule(_ context.Context, _, _ *RetryItem) error { return nil }
func (s *mockStoreWithLoadAll) LoadAll(_ context.Context) ([]*RetryItem, error) {
	return s.items, s.loadAllErr
}
func (s *mockStoreWithLoadAll) Close() error { return nil }

// testDeadLetterHandler implements DeadLetterHandler
type testDeadLetterHandler struct {
	called atomic.Bool
}

func (h *testDeadLetterHandler) OnDeadLetter(_ context.Context, _ types.Message, _ error) error {
	h.called.Store(true)
	return nil
}

// failingDeadLetterHandler implements DeadLetterHandler that always fails
type failingDeadLetterHandler struct{}

func (h *failingDeadLetterHandler) OnDeadLetter(_ context.Context, _ types.Message, _ error) error {
	return errors.New("dead letter failed")
}

// newTestAsyncRetryEngine 创建测试用异步引擎（无 store）
func newTestAsyncRetryEngine(t *testing.T, maxRetry int, handlerTimeout time.Duration) *asyncRetryEngine {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	return newAsyncRetryEngineWithStore("test-group", handler, maxRetry,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		handlerTimeout, 1, nil, nil, nil)
}

// --- group 接线与安置失败零标记（维度化契约补测）---

// group 维度经构造闭包接线：engine 持有的指标实例即注册时传入实例
// （per-registration 接线断言；group label 语义由 mq 仓 metrics 测试锁定）。
func TestAsyncRetryEngine_GroupWiring(t *testing.T) {
	m := metrics.NewConsumerMetrics("kafka", "g1")
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	eng := newAsyncRetryEngineWithStore("g1", handler, 0,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, nil, nil, m)

	require.Same(t, m, eng.metrics, "engine 应持有构造传入的同一指标实例")
}

// countingStrategy 计数 CommitStrategy 全部方法调用。
type countingStrategy struct {
	calls atomic.Int32
}

func (c *countingStrategy) OnSuccess(ctx context.Context, session sarama.ConsumerGroupSession, item *RetryItem) {
	c.calls.Add(1)
}
func (c *countingStrategy) OnExhausted(ctx context.Context, session sarama.ConsumerGroupSession, item *RetryItem) {
	c.calls.Add(1)
}
func (c *countingStrategy) OnScheduleFailed(ctx context.Context, session sarama.ConsumerGroupSession, item *RetryItem) {
	c.calls.Add(1)
}
func (c *countingStrategy) StartWorkers(ctx context.Context, wg *sync.WaitGroup, processFn func(ctx context.Context, item *RetryItem)) {
}
func (c *countingStrategy) OnClearSession() {
	c.calls.Add(1)
}
func (c *countingStrategy) OnShutdown(shutdownCtx context.Context) {
	c.calls.Add(1)
}
func (c *countingStrategy) MarkImmediate(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	c.calls.Add(1)
}
func (c *countingStrategy) OnEnqueue(msg *sarama.ConsumerMessage) {
	c.calls.Add(1)
}

type failingDeadLetter struct{}

func (failingDeadLetter) OnDeadLetter(ctx context.Context, msg types.Message, lastErr error) error {
	return errors.New("dead letter down")
}

// 安置失败（HandleExhausted 返 false）时零标记：不 MarkMessage、不触发任何
// 提交策略动作——偏移不提交，由上层决定补偿。
func TestAsyncRetry_DeadLetterFailZeroMarks(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("handler boom")
	})
	eng := newAsyncRetryEngineWithStore("g1", handler, 0,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, nil, nil, nil)

	cs := &countingStrategy{}
	eng.strategy = cs
	eng.deadLetter = failingDeadLetter{}

	session := newMockSession()
	msg := &sarama.ConsumerMessage{
		Topic: "orders", Partition: 0, Offset: 42, Value: []byte("hello"),
	}

	assert.NotPanics(t, func() {
		eng.OnMessage(context.Background(), session, msg)
	})

	assert.Empty(t, session.marks, "安置失败路径不应 MarkMessage")
	assert.Zero(t, cs.calls.Load(), "安置失败路径不应触发任何提交策略动作")
}

// --- 终审挂账清偿补测 ---

// group 接线的引擎调用行为：handler 成功轮经 engine 真调 metrics 实例
// （kafka.consumer.messages{topic,group,outcome} 真数据点，不止实例同一性）。
func TestAsyncRetryEngine_GroupWiringBehavior(t *testing.T) {
	reader := newProducerReader(t)

	m := metrics.NewConsumerMetrics("kafka", "g1")
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	eng := newAsyncRetryEngineWithStore("g1", handler, 0,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, nil, nil, m)

	session := newMockSession()
	msg := &sarama.ConsumerMessage{
		Topic: "orders", Partition: 0, Offset: 7, Value: []byte("hello"),
	}
	eng.OnMessage(context.Background(), session, msg)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	found := false
	for _, sm := range rm.ScopeMetrics {
		for _, met := range sm.Metrics {
			if met.Name != "kafka.consumer.messages" {
				continue
			}
			sum, ok := met.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				topic, _ := dp.Attributes.Value(attribute.Key("topic"))
				group, _ := dp.Attributes.Value(attribute.Key("group"))
				outcome, _ := dp.Attributes.Value(attribute.Key("outcome"))
				if topic.AsString() == "orders" && group.AsString() == "g1" && outcome.AsString() == "success" {
					assert.Equal(t, int64(1), dp.Value)
					found = true
				}
			}
		}
	}
	assert.True(t, found, "引擎成功轮应产生 group=g1 的消费指标数据点")
}

// countingStrategyV2 分方法计数（Schedule 失败分支断言口径）。
type countingStrategyV2 struct {
	markImmediateCalls    atomic.Int32
	onScheduleFailedCalls atomic.Int32
}

func (c *countingStrategyV2) OnSuccess(ctx context.Context, session sarama.ConsumerGroupSession, item *RetryItem) {
}
func (c *countingStrategyV2) OnExhausted(ctx context.Context, session sarama.ConsumerGroupSession, item *RetryItem) {
}
func (c *countingStrategyV2) OnScheduleFailed(ctx context.Context, session sarama.ConsumerGroupSession, item *RetryItem) {
	c.onScheduleFailedCalls.Add(1)
}
func (c *countingStrategyV2) StartWorkers(ctx context.Context, wg *sync.WaitGroup, processFn func(ctx context.Context, item *RetryItem)) {
}
func (c *countingStrategyV2) OnClearSession() {
}
func (c *countingStrategyV2) OnShutdown(shutdownCtx context.Context) {
}
func (c *countingStrategyV2) MarkImmediate(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	c.markImmediateCalls.Add(1)
}
func (c *countingStrategyV2) OnEnqueue(msg *sarama.ConsumerMessage) {
}

// Schedule 失败降级分支与 maxRetry=0 直耗尽共用「安置失败零标记」出口：
// store 调度失败 + 死信安置失败 → 不 MarkMessage、不 MarkImmediate、
// 不 OnScheduleFailed（偏移不提交，由上层补偿）。
func TestAsyncRetry_ScheduleFailDeadLetterFailZeroMarks(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("handler boom")
	})
	store := &mockStoreWithLoadAll{scheduleErr: errors.New("store down")}
	eng := newAsyncRetryEngineWithStore("g1", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	cs := &countingStrategyV2{}
	eng.strategy = cs
	eng.deadLetter = failingDeadLetter{}

	session := newMockSession()
	msg := &sarama.ConsumerMessage{
		Topic: "orders", Partition: 0, Offset: 43, Value: []byte("hello"),
	}

	assert.NotPanics(t, func() {
		eng.OnMessage(context.Background(), session, msg)
	})

	assert.Empty(t, session.marks, "Schedule 失败+安置失败路径不应 MarkMessage")
	assert.Zero(t, cs.markImmediateCalls.Load(), "不应 MarkImmediate")
	assert.Zero(t, cs.onScheduleFailedCalls.Load(), "安置失败时不应 OnScheduleFailed")
}

// --- 停机/再均衡取消护栏（安置前 ctx 检查）---

// TestAsyncRetryExhaustedSkippedWhenCtxCancelled maxRetry=0 直耗尽路径：
// 消息处理失败时 ctx 已取消（停机或再均衡）——取消不等于失败，不应触发
// 耗尽安置（死信/失败处理器不调）也不应提交 offset，消息保留待重投后
// 走完整处理链（对齐 sync 形态既有护栏契约）。
func TestAsyncRetryExhaustedSkippedWhenCtxCancelled(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("handler boom")
	})
	eng := newAsyncRetryEngineWithStore("g1", handler, 0,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, nil, nil, nil)

	dl := &testDeadLetterHandler{}
	eng.deadLetter = dl

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	session := newMockSession()
	msg := &sarama.ConsumerMessage{
		Topic: "orders", Partition: 0, Offset: 42, Value: []byte("hello"),
	}

	eng.OnMessage(ctx, session, msg)

	assert.False(t, dl.called.Load(), "ctx 取消时不应触发死信安置")
	assert.Empty(t, session.marks, "ctx 取消时不应提交 offset（消息保留重投）")
}

// TestAsyncRetryScheduleFailSkippedWhenCtxCancelled Schedule 失败降级路径：
// 入队失败（可为 ctx 取消本身所致）时 ctx 已取消——不应降级为耗尽安置，
// 也不应提交 offset，消息保留待重投。
func TestAsyncRetryScheduleFailSkippedWhenCtxCancelled(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("handler boom")
	})
	store := &failScheduleStore{}
	eng := newAsyncRetryEngineWithStore("g1", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	dl := &testDeadLetterHandler{}
	eng.deadLetter = dl

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	session := newMockSession()
	msg := &sarama.ConsumerMessage{
		Topic: "orders", Partition: 0, Offset: 43, Value: []byte("hello"),
	}

	eng.OnMessage(ctx, session, msg)

	assert.False(t, dl.called.Load(), "ctx 取消时不应触发死信安置")
	assert.Empty(t, session.marks, "ctx 取消时不应提交 offset（消息保留重投）")
}

// ctxErrScheduleStore 入队遇取消 ctx 报错（对齐真实 Redis 形态：写入挂在
// 取消 ctx 上失败），健康 ctx 入队成功；scheduleOkCalls 记成功入队次数。
type ctxErrScheduleStore struct {
	scheduleOkCalls atomic.Int32
}

func (s *ctxErrScheduleStore) Schedule(ctx context.Context, _ *RetryItem) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	s.scheduleOkCalls.Add(1)
	return nil
}
func (s *ctxErrScheduleStore) Fetch(_ context.Context, _ time.Time, _ int) ([]*RetryItem, error) {
	return nil, nil
}
func (s *ctxErrScheduleStore) Remove(_ context.Context, _ *RetryItem) error        { return nil }
func (s *ctxErrScheduleStore) Reschedule(_ context.Context, _, _ *RetryItem) error { return nil }
func (s *ctxErrScheduleStore) LoadAll(_ context.Context) ([]*RetryItem, error)     { return nil, nil }
func (s *ctxErrScheduleStore) Close() error                                        { return nil }

// TestAsyncRetryScheduleFailCancelledOnRetryCountedOnce 停机取消路径 OnRetry
// 不跨重投重复计数：取消轮（入队因取消失败→不安置不提交、消息保留重投）
// 不应先于护栏触发安置指标；重投轮（ctx 健康）入队成功记恰一次。取消轮
// 先行计数会使同一条消息的同一轮失败计两次，retries 指标失真。
func TestAsyncRetryScheduleFailCancelledOnRetryCountedOnce(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithMeterProvider(
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
	)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })

	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("handler boom")
	})
	store := &ctxErrScheduleStore{}
	eng := newAsyncRetryEngineWithStore("g1", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, metrics.NewConsumerMetrics("kafka", "g1"))

	dl := &testDeadLetterHandler{}
	eng.deadLetter = dl

	session := newMockSession()
	msg := &sarama.ConsumerMessage{
		Topic: "orders", Partition: 0, Offset: 43, Value: []byte("hello"),
	}

	// 取消轮：入队失败（可为取消本身所致）→ 不安置不提交、消息保留重投
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	eng.OnMessage(ctx, session, msg)

	assert.Empty(t, session.marks, "取消轮不应提交 offset（消息保留重投）")
	assert.Zero(t, store.scheduleOkCalls.Load(), "取消轮不应完成入队")
	assert.False(t, dl.called.Load(), "取消轮不应触发死信安置")

	// 重投轮：ctx 健康 → 入队成功、直接标记提交（健康路径行为不变）
	eng.OnMessage(context.Background(), session, msg)
	assert.Len(t, session.marks, 1, "重投轮健康路径应照常提交")
	assert.Equal(t, int32(1), store.scheduleOkCalls.Load(), "重投轮应完成入队恰一次")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	assert.Equal(t, int64(1), metricSum(t, rm, "kafka.consumer.retries",
		map[string]string{"topic": "orders", "group": "g1"}),
		"取消+重投全程 OnRetry 应恰计一次")
}

// TestAsyncRetryCancelledSkipsOnEnqueueWatermark 停机取消路径不触发
// OnEnqueue（watermark 形态仅 trackPartition、无提交语义）：取消轮不
// 跟踪 partition 也不入队，ClearSession 的 ResetPartition 作用域与跟踪
// 集合一致（空集零动作）；健康路径的跟踪与重置行为不变（既有
// TestAsyncRetry_ClearSession_WithWatermarkReset 守护）。
func TestAsyncRetryCancelledSkipsOnEnqueueWatermark(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("handler boom")
	})
	store := NewMemoryRetryStore()
	eng := newAsyncRetryEngineWithStore("g1", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, store, nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	session := newMockSession()
	msg := &sarama.ConsumerMessage{
		Topic: "orders", Partition: 0, Offset: 43, Value: []byte("hello"),
	}
	eng.OnMessage(ctx, session, msg)

	ws, ok := eng.strategy.(*watermarkStrategy)
	require.True(t, ok, "MemoryRetryStore 应装配 watermark 策略")
	ws.tpMu.Lock()
	tracked := len(ws.trackedParts)
	ws.tpMu.Unlock()
	assert.Zero(t, tracked, "取消轮不应跟踪 partition（OnEnqueue 未触发）")

	items, err := store.LoadAll(context.Background())
	require.NoError(t, err)
	assert.Empty(t, items, "取消轮不应入队重试项")

	// 空跟踪集合下 ClearSession 幂等（无 ResetPartition 动作也不破坏）
	assert.NotPanics(t, func() { eng.ClearSession() })
}

// TestAsyncRetryProcessRetryExhaustedSkippedWhenCtxCancelled 重试轮耗尽路径：
// 重试项处理失败且已达重试上限时 ctx 已取消——不应触发耗尽安置，也不应
// 提交 offset，消息保留待重投（worker 侧会话为引擎持有会话）。
func TestAsyncRetryProcessRetryExhaustedSkippedWhenCtxCancelled(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("handler boom")
	})
	eng := newAsyncRetryEngineWithStore("g1", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, 1, nil, nil, nil)

	dl := &testDeadLetterHandler{}
	eng.deadLetter = dl

	session := newMockSession()
	eng.sessionMu.Lock()
	eng.session = session
	eng.sessionMu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	item := &RetryItem{
		Topic: "orders", Partition: 0, Offset: 44, Value: []byte("hello"),
		Attempt: 1, // 已达 maxRetry，走耗尽安置段
	}

	eng.processRetry(ctx, item)

	assert.False(t, dl.called.Load(), "ctx 取消时不应触发死信安置")
	assert.Empty(t, session.marks, "ctx 取消时不应提交 offset（消息保留重投）")
}

// TestAsyncRetry_WaitDone_WaitPanicStillSignals 停机等待吞 panic 后仍须发完成
// 信号：worker 的异步 wg.Add 撞上 OnShutdown 的 wg.Wait 返回窗口时，Wait 自身
// 会 panic（"sync: WaitGroup is reused before previous Wait has returned"）——
// 若只 recover 留痕不发信号，OnShutdown 的 select 将挂在无期限 ctx 上（停机悬挂）。
func TestAsyncRetry_WaitDone_WaitPanicStillSignals(t *testing.T) {
	var logged atomic.Bool
	logger := &panicTestLogger{recovered: &logged}

	done := waitDone(func() {
		panic("sync: WaitGroup is reused before previous Wait has returned")
	}, logger)

	select {
	case <-done:
		// panic 被吞仍收到完成信号——停机收敛
	case <-time.After(2 * time.Second):
		t.Fatal("wait panic 被吞后完成信号未发出：停机等待将悬挂")
	}
	assert.True(t, logged.Load(), "panic 应经 error 级日志留痕")
}

// TestAsyncRetry_WaitDone_NormalWaitSignals 正常返回路径完成信号照发。
func TestAsyncRetry_WaitDone_NormalWaitSignals(t *testing.T) {
	done := waitDone(func() {}, nil)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("正常 wait 的完成信号未发出")
	}
}
