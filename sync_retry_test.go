package kafka

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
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

type mockConsumerGroupSession struct {
	ctx   context.Context
	marks []*sarama.ConsumerMessage
}

func newMockSession() *mockConsumerGroupSession {
	return &mockConsumerGroupSession{ctx: context.Background()}
}
func (m *mockConsumerGroupSession) Claims() map[string][]int32               { return nil }
func (m *mockConsumerGroupSession) MemberID() string                         { return "test-member" }
func (m *mockConsumerGroupSession) GenerationID() int32                      { return 1 }
func (m *mockConsumerGroupSession) MarkOffset(string, int32, int64, string)  {}
func (m *mockConsumerGroupSession) Commit()                                  {}
func (m *mockConsumerGroupSession) ResetOffset(string, int32, int64, string) {}
func (m *mockConsumerGroupSession) MarkMessage(msg *sarama.ConsumerMessage, _ string) {
	m.marks = append(m.marks, msg)
}
func (m *mockConsumerGroupSession) Context() context.Context { return m.ctx }
func (m *mockConsumerGroupSession) Close()                   {}

func TestSyncRetry_Success(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	strategy := newSyncRetryStrategy("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(context.Background(), session, msg)
	if len(session.marks) != 1 {
		t.Errorf("expected 1 marked message, got %d", len(session.marks))
	}
}

func TestSyncRetry_RetryThenSuccess(t *testing.T) {
	attempt := 0
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		attempt++
		if attempt < 3 {
			return errors.New("fail")
		}
		return nil
	})
	strategy := newSyncRetryStrategy("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(context.Background(), session, msg)
	if len(session.marks) != 1 {
		t.Errorf("expected 1 marked message after retry success, got %d", len(session.marks))
	}
}

func TestSyncRetry_Exhausted(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("always fail")
	})
	strategy := newSyncRetryStrategy("test-group", handler, 2,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(context.Background(), session, msg)
	// 重试耗尽且无 DeadLetterHandler，内核返回 true -> MarkMessage
	if len(session.marks) != 1 {
		t.Errorf("expected 1 marked message after exhausted, got %d", len(session.marks))
	}
}

func TestSyncRetry_SetFailedHandler(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	strategy := newSyncRetryStrategy("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)

	strategy.SetFailedHandler(types.FailedHandlerFunc(func(ctx context.Context, msg types.Message, err error) {
	}))
	assert.NotNil(t, strategy.failedHandler)
}

func TestSyncRetry_SetDeadLetterHandler(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	strategy := newSyncRetryStrategy("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)

	dl := &testDeadLetterHandler{}
	strategy.SetDeadLetterHandler(dl)
	assert.NotNil(t, strategy.deadLetter)
}

func TestSyncRetry_SetSession(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	strategy := newSyncRetryStrategy("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	// SetSession is a no-op for sync strategy
	strategy.SetSession(newMockSession())
}

func TestSyncRetry_ClearSession(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	strategy := newSyncRetryStrategy("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	// ClearSession is a no-op for sync strategy
	strategy.ClearSession()
}

func TestSyncRetry_OnShutdown(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return nil
	})
	strategy := newSyncRetryStrategy("test-group", handler, 3,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	// OnShutdown is a no-op for sync strategy
	strategy.OnShutdown(context.Background())
}

func TestSyncRetry_ContextCancelled(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("fail")
	})
	strategy := newSyncRetryStrategy("test-group", handler, 10,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(ctx, session, msg)
	// Should return early due to cancelled context
}

func TestSyncRetry_TotalTimeoutExceeded(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		time.Sleep(50 * time.Millisecond)
		return errors.New("fail")
	})
	strategy := newSyncRetryStrategy("test-group", handler, 100,
		&retry.ExponentialDelay{Base: 10 * time.Millisecond, Max: 100 * time.Millisecond},
		100*time.Millisecond, // total timeout
		nil, nil,
	)

	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(context.Background(), session, msg)
	// Should stop retrying after total timeout exceeded
}

func TestSyncRetry_ExhaustedWithDeadLetter(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("always fail")
	})

	dl := &testDeadLetterHandler{}
	strategy := newSyncRetryStrategy("test-group", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	strategy.SetDeadLetterHandler(dl)

	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(context.Background(), session, msg)
	assert.True(t, dl.called.Load())
	// Dead letter handler succeeded -> kernel returns true -> MarkMessage
	assert.Len(t, session.marks, 1)
}

func TestSyncRetry_ExhaustedWithDeadLetterFail(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("always fail")
	})

	dl := &failingDeadLetterHandler{}
	strategy := newSyncRetryStrategy("test-group", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	strategy.SetDeadLetterHandler(dl)

	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(context.Background(), session, msg)
	// Dead letter handler failed -> kernel returns false -> no MarkMessage
	assert.Len(t, session.marks, 0)
}

func TestSyncRetry_ExhaustedWithFailedHandler(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("always fail")
	})

	fhCalled := false
	fh := types.FailedHandlerFunc(func(ctx context.Context, msg types.Message, err error) {
		fhCalled = true
	})
	strategy := newSyncRetryStrategy("test-group", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, nil, nil,
	)
	strategy.SetFailedHandler(fh)

	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(context.Background(), session, msg)
	assert.True(t, fhCalled)
	// Failed handler called -> kernel returns true -> MarkMessage
	assert.Len(t, session.marks, 1)
}

func TestSyncRetry_ExhaustedWithLogger(t *testing.T) {
	handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
		return errors.New("always fail")
	})

	var buf bytes.Buffer
	logger := logutil.NewSlogLogger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError})))

	strategy := newSyncRetryStrategy("test-group", handler, 1,
		&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
		0, logger, nil,
	)
	strategy.SetFailedHandler(DefaultFailedHandlerFunc(logger))

	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(context.Background(), session, msg)
	// failedHandler should have logged the error
	assert.Contains(t, buf.String(), "message consume failed")
}

// TestSyncRetry_DeadLetterFailedNotCommitted 耗尽决策回归门：
// 死信处理器失败 -> 内核返回 false -> 不提交 offset；死信成功 -> 提交 offset。
func TestSyncRetry_DeadLetterFailedNotCommitted(t *testing.T) {
	newStrategy := func(dl types.DeadLetterHandler) *syncRetryStrategy {
		handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return errors.New("always fail")
		})
		strategy := newSyncRetryStrategy("test-group", handler, 1,
			&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
			0, nil, nil,
		)
		strategy.SetDeadLetterHandler(dl)
		return strategy
	}
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 7, Value: []byte("hello")}

	t.Run("dead letter failed, offset not committed", func(t *testing.T) {
		session := newMockSession()
		newStrategy(&failingDeadLetterHandler{}).OnMessage(context.Background(), session, msg)
		assert.Empty(t, session.marks, "死信处理失败时不应提交 offset")
	})

	t.Run("dead letter succeeded, offset committed", func(t *testing.T) {
		session := newMockSession()
		newStrategy(&testDeadLetterHandler{}).OnMessage(context.Background(), session, msg)
		assert.Len(t, session.marks, 1, "死信处理成功时应提交 offset")
		assert.Equal(t, msg, session.marks[0])
	})
}

// TestSyncRetry_ExhaustedMetrics 耗尽指标经内核埋点且不重复计数：
// messages{outcome=error} 恒计一次；dead_letters 仅在存在死信处理器时计。
func TestSyncRetry_ExhaustedMetrics(t *testing.T) {
	runExhausted := func(t *testing.T, dl types.DeadLetterHandler) *sdkmetric.ManualReader {
		t.Helper()
		reader := sdkmetric.NewManualReader()
		telemetry.SetProvider(telemetry.NewProvider(telemetry.WithMeterProvider(
			sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
		)))
		t.Cleanup(func() { telemetry.SetProvider(nil) })

		handler := types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return errors.New("always fail")
		})
		strategy := newSyncRetryStrategy("test-group", handler, 1,
			&retry.ExponentialDelay{Base: time.Millisecond, Max: time.Second},
			0, nil, metrics.NewConsumerMetrics("kafka", "test-group"),
		)
		if dl != nil {
			strategy.SetDeadLetterHandler(dl)
		}
		strategy.OnMessage(context.Background(), newMockSession(),
			&sarama.ConsumerMessage{Topic: "orders", Partition: 0, Offset: 1, Value: []byte("hello")})
		return reader
	}

	t.Run("with dead letter handler", func(t *testing.T) {
		reader := runExhausted(t, &testDeadLetterHandler{})

		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		assert.Equal(t, int64(1), metricSum(t, rm, "kafka.consumer.messages",
			map[string]string{"topic": "orders", "group": "test-group", "outcome": "error"}))
		assert.Equal(t, int64(1), metricSum(t, rm, "kafka.consumer.dead_letters",
			map[string]string{"topic": "orders", "group": "test-group"}))
		assert.Equal(t, int64(1), metricSum(t, rm, "kafka.consumer.retries",
			map[string]string{"topic": "orders", "group": "test-group"}))
	})

	t.Run("without dead letter handler", func(t *testing.T) {
		reader := runExhausted(t, nil)

		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		assert.Equal(t, int64(1), metricSum(t, rm, "kafka.consumer.messages",
			map[string]string{"topic": "orders", "group": "test-group", "outcome": "error"}))
		assert.Equal(t, int64(0), metricSum(t, rm, "kafka.consumer.dead_letters",
			map[string]string{"topic": "orders", "group": "test-group"}), "无死信处理器时不应计 dead_letters")
		assert.Equal(t, int64(1), metricSum(t, rm, "kafka.consumer.retries",
			map[string]string{"topic": "orders", "group": "test-group"}))
	})
}

// metricSum 按指标名与期望属性子集取 Int64 Sum 数据点值；不存在视为 0。
func metricSum(t *testing.T, rm metricdata.ResourceMetrics, name string, want map[string]string) int64 {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s 应为 Int64 Sum，实际 %T", name, m.Data)
			}
			for _, dp := range sum.DataPoints {
				matched := true
				for k, v := range want {
					if got, ok := dp.Attributes.Value(attribute.Key(k)); !ok || got.AsString() != v {
						matched = false
						break
					}
				}
				if matched {
					return dp.Value
				}
			}
		}
	}
	return 0
}

// TestSyncRetry_CancelDuringHandleSkipsSettle 停机中断（处理中 ctx 取消）
// 不进耗尽安置：不安置（failedstore 不收非失败记录）、不提交 offset——
// 与内核契约对齐（取消≠失败，消息重投后走完整重试链）。
func TestSyncRetry_CancelDuringHandleSkipsSettle(t *testing.T) {
	var settleCalled bool
	failedFn := func(_ context.Context, _ types.Message, _ error) {
		settleCalled = true
	}

	ctx, cancel := context.WithCancel(context.Background())
	handler := types.FuncHandler(func(_ context.Context, _ types.Message) error {
		cancel() // 停机打断处理（循环顶部检查已过、耗尽分支未到）
		return errors.New("interrupted")
	})
	strategy := newSyncRetryStrategy("test-group", handler, 0,
		&retry.FixedDelay{Wait: time.Millisecond},
		0, nil, nil,
	)
	strategy.SetFailedHandler(failedFn)

	session := newMockSession()
	msg := &sarama.ConsumerMessage{Topic: "test", Partition: 0, Offset: 1, Value: []byte("hello")}
	strategy.OnMessage(ctx, session, msg)

	if settleCalled {
		t.Error("停机中断不得进入耗尽安置")
	}
	if len(session.marks) != 0 {
		t.Errorf("停机中断不得提交 offset，实际 %d 条", len(session.marks))
	}
}
