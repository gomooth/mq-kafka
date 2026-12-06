package kafka

import (
	"context"
	"time"

	"github.com/IBM/sarama"
	"github.com/gomooth/framework/retry"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	mqretry "github.com/gomooth/mq/retry"
	"github.com/gomooth/mq/types"
)

// retryStrategy 重试策略接口（未导出）
type retryStrategy interface {
	OnMessage(ctx context.Context, session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage)
	SetSession(session sarama.ConsumerGroupSession)
	ClearSession()
	OnShutdown(ctx context.Context)
}

// syncRetryStrategy 同步阻塞重试策略
type syncRetryStrategy struct {
	consumerGroup   string
	handler         types.IHandler
	maxRetry        int
	backoff         retry.BackoffStrategy
	handlerTimeout  time.Duration
	maxTotalTimeout time.Duration
	logger          logutil.Logger
	metrics         *metrics.ConsumerMetrics
	failedHandler   types.FailedHandlerFunc
	deadLetter      types.DeadLetterHandler
}

func newSyncRetryStrategy(
	cg string,
	handler types.IHandler,
	maxRetry int,
	backoff retry.BackoffStrategy,
	handlerTimeout time.Duration,
	maxTotalTimeout time.Duration,
	logger logutil.Logger,
	metrics *metrics.ConsumerMetrics,
) *syncRetryStrategy {
	return &syncRetryStrategy{
		consumerGroup:   cg,
		handler:         handler,
		maxRetry:        maxRetry,
		backoff:         backoff,
		handlerTimeout:  handlerTimeout,
		maxTotalTimeout: maxTotalTimeout,
		logger:          logger,
		metrics:         metrics,
	}
}

// SetFailedHandler 设置失败处理器
func (s *syncRetryStrategy) SetFailedHandler(fn types.FailedHandlerFunc) {
	s.failedHandler = fn
}

// SetDeadLetterHandler 设置死信处理器
func (s *syncRetryStrategy) SetDeadLetterHandler(h types.DeadLetterHandler) {
	s.deadLetter = h
}

func (s *syncRetryStrategy) OnMessage(ctx context.Context, session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	// P8 修复：移除 "message claimed" 重复日志

	var lastErr error
	var startTime time.Time
	if s.maxTotalTimeout > 0 {
		startTime = time.Now()
	}

	for attempt := 0; attempt <= s.maxRetry; attempt++ {
		// 总超时检查
		if s.maxTotalTimeout > 0 && attempt > 0 {
			if time.Since(startTime) >= s.maxTotalTimeout {
				if s.logger != nil {
					s.logger.Warn("sync retry total timeout exceeded",
						"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset,
						"attempt", attempt, "maxTotalTimeout", s.maxTotalTimeout,
					)
				}
				break
			}
		}

		// context 取消检查
		if ctx.Err() != nil {
			return
		}

		kafkaMsg := types.NewKafkaMessage(s.consumerGroup, msg.Topic, msg.Value)
		// 单次处理超时（WithHandlerTimeout；0=禁用直传原 ctx）——超时
		// 错误走既有重试路径，语义与 async 形态一致
		hctx := ctx
		var cancel context.CancelFunc
		if s.handlerTimeout > 0 {
			hctx, cancel = context.WithTimeout(ctx, s.handlerTimeout)
			defer cancel()
		}
		err := s.handler.Handle(hctx, kafkaMsg)
		if err == nil {
			session.MarkMessage(msg, "")
			if s.metrics != nil {
				s.metrics.OnSuccess(msg.Topic)
			}
			return
		}

		lastErr = err

		if attempt < s.maxRetry {
			if s.metrics != nil {
				s.metrics.OnRetry(msg.Topic)
			}
			delay := s.backoff.Delay(uint(attempt))
			select {
			case <-time.After(delay):
			case <-session.Context().Done():
				return
			}
		}
	}

	// 停机中断（处理中 ctx 取消）：非失败，不安置不提交——消息重投后
	// 走完整重试链（与内核 SyncStrategy 契约对齐：取消≠失败）
	if ctx.Err() != nil {
		return
	}

	// 重试耗尽：决策段委托共享内核（内核计 OnError/OnDeadLetter，本身不记日志）
	kafkaMsg := types.NewKafkaMessage(s.consumerGroup, msg.Topic, msg.Value)
	handled, dlErr := mqretry.HandleExhausted(ctx, s.metrics, s.deadLetter, s.failedHandler, kafkaMsg, lastErr)
	if !handled {
		if s.logger != nil {
			s.logger.Error("dead letter handler failed, offset not committed",
				"topic", msg.Topic, "offset", msg.Offset, "error", dlErr)
		}
		return
	}
	session.MarkMessage(msg, "")
}

func (s *syncRetryStrategy) SetSession(sarama.ConsumerGroupSession) {}
func (s *syncRetryStrategy) ClearSession()                          {}
func (s *syncRetryStrategy) OnShutdown(_ context.Context)           {}
