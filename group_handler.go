package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/IBM/sarama"
	"github.com/gomooth/framework/retry"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
	"go.opentelemetry.io/otel/codes"
)

// groupHandler sarama.ConsumerGroupHandler 适配器（未导出）
type groupHandler struct {
	consumerGroup string
	handler       types.IHandler
	strategy      retryStrategy
	logger        *slog.Logger
}

// groupHandlerConf groupHandler 的配置
type groupHandlerConf struct {
	Logger                   *slog.Logger
	Handler                  types.IHandler
	MaxRetry                 int
	Backoff                  retry.BackoffStrategy
	FailedHandler            types.FailedHandlerFunc
	DeadLetter               types.DeadLetterHandler
	RetryMode                types.RetryMode
	RetryWorkers             int
	RetryStore               RetryStore
	Metrics                  interface{} // 使用 interface{} 避免循环导入
	HandlerTimeout           time.Duration
	SyncRetryMaxTotalTimeout time.Duration
}

func newGroupHandler(cg string, conf *groupHandlerConf) *groupHandler {
	backoff := conf.Backoff
	if backoff == nil {
		backoff = &retry.ExponentialDelay{Base: 10 * time.Second, Max: 5 * time.Minute}
	}

	logger := conf.Logger
	if logger == nil {
		logger = slog.Default()
	}
	internalLogger := logutil.NewSlogLogger(logger)

	// 注入默认 failedHandler（若用户未设置）
	failedHandler := conf.FailedHandler
	if failedHandler == nil {
		failedHandler = DefaultFailedHandlerFunc(internalLogger)
	}

	m, _ := conf.Metrics.(*metrics.ConsumerMetrics)

	var strategy retryStrategy

	switch conf.RetryMode {
	case types.RetryModeRequeue: // kafka maps Async to Requeue
		store := conf.RetryStore
		if store == nil {
			// 默认使用 MemoryRetryStore（水位线模式）
			store = NewMemoryRetryStore()
		}
		numWorkers := conf.RetryWorkers
		if numWorkers <= 0 {
			numWorkers = runtime.NumCPU()
			if numWorkers < 1 {
				numWorkers = 1
			}
		}
		engine := newAsyncRetryEngineWithStore(cg, conf.Handler, conf.MaxRetry, backoff,
			conf.HandlerTimeout, numWorkers, store, internalLogger, m)
		engine.SetFailedHandler(failedHandler)
		engine.SetDeadLetterHandler(conf.DeadLetter)
		strategy = engine
	default: // RetryModeSync
		if conf.MaxRetry > 1 && logger != nil {
			logger.Warn("sync retry mode may block partition for extended periods, "+
				"consider using RetryModeAsync for production",
				"maxRetry", conf.MaxRetry, "syncRetryMaxTotalTimeout", conf.SyncRetryMaxTotalTimeout)
		}
		s := newSyncRetryStrategy(cg, conf.Handler, conf.MaxRetry, backoff,
			conf.HandlerTimeout, conf.SyncRetryMaxTotalTimeout, internalLogger, m)
		s.SetFailedHandler(failedHandler)
		s.SetDeadLetterHandler(conf.DeadLetter)
		strategy = s
	}

	return &groupHandler{
		consumerGroup: cg,
		handler:       conf.Handler,
		strategy:      strategy,
		logger:        logger,
	}
}

func (g *groupHandler) Setup(session sarama.ConsumerGroupSession) error {
	g.strategy.SetSession(session)
	return nil
}

func (g *groupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	g.strategy.ClearSession()
	return nil
}

func (g *groupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			// P8 修复：此处不输出 "message claimed" 调试日志

			g.processMessage(session, msg)
		case <-session.Context().Done():
			return nil
		}
	}
}

// panicBackoff 消息级 panic 后的最小退避（包级变量供测试缩短注入）：
// 消息不提交由分区重投，防同一条毒消息零延迟回流形成热循环。
var panicBackoff = time.Second

// processMessage 单条消息处理：span 创建 → strategy.OnMessage → span.End。
// panic 就地消化（不得上抛：ConsumeClaim 跑在 sarama 分区 goroutine 内，
// 上抛会杀进程）——span 标记 Error、落 panic 日志（限频防毒消息刷屏）、
// span.End 后最小退避再继续循环（退避可被停机 ctx 打断；置于 End 后防
// span 时长被退避灌水）；消息不 MarkMessage → 分区重投（at-least-once
// 保持）。defer 注册序（执行倒序）：退避 → span.End → recover——日志时
// span 在录（Injector 注入 trace_id 前提），退避时 span 已 End。
func (g *groupHandler) processMessage(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	ctx, span := startConsumerSpan(session.Context(), msg)
	backoffNeeded := false
	defer func() {
		if backoffNeeded {
			select {
			case <-ctx.Done():
			case <-time.After(panicBackoff):
			}
		}
	}()
	defer span.End()
	defer func() {
		if r := recover(); r != nil {
			backoffNeeded = true
			span.RecordError(fmt.Errorf("panic: %v", r))
			span.SetStatus(codes.Error, fmt.Sprintf("panic: %v", r))
			if logutil.ShouldEmit(fmt.Sprintf("panic:kafka:%s", msg.Topic), 256) {
				g.logger.ErrorContext(ctx, "kafka consume handler panic",
					"topic", msg.Topic,
					"partition", msg.Partition,
					"offset", msg.Offset,
					"panic", r,
					"stack", string(debug.Stack()),
				)
			}
		}
	}()
	g.strategy.OnMessage(ctx, session, msg)
}

// Shutdown 通知重试策略排空队列并关闭
func (g *groupHandler) Shutdown(ctx context.Context) {
	g.strategy.OnShutdown(ctx)
}
