package kafka

import (
	"context"
	"errors"
	"time"

	"github.com/gomooth/mq/types"
)

// ProducerConfig kafka 生产者装配参数。
type ProducerConfig struct {
	Addrs []string
}

// NewProducer 创建生产者实例（空 Addrs 构造即报错，不静默延迟到启动；
// mock 测试经白盒注入 engine.inner，不走本构造）。
func NewProducer(cfg ProducerConfig, opts ...ProducerOption) (types.IProducer, error) {
	if len(cfg.Addrs) == 0 {
		return nil, errors.New("kafka producer addrs not configured")
	}
	pc := producerConfig{
		timeout: 5 * time.Second,
	}
	for _, opt := range opts {
		opt(&pc)
	}

	engine := newProducerEngine(cfg.Addrs, &pc)
	return &producerImpl{engine: engine}, nil
}

// producerImpl 生产者实现，包装 producerEngine 并实现 IProducer 接口
type producerImpl struct {
	engine *producerEngine
}

// 编译时接口检查
var _ types.IProducer = (*producerImpl)(nil)

func (p *producerImpl) Start(ctx context.Context) error {
	return p.engine.Start(ctx)
}

func (p *producerImpl) Shutdown(ctx context.Context) error {
	return p.engine.Shutdown(ctx)
}

func (p *producerImpl) Produce(ctx context.Context, dest string, message []byte, opts ...types.ProduceOption) error {
	return p.engine.Produce(ctx, dest, message, opts...)
}

func (p *producerImpl) ProduceBatch(ctx context.Context, dest string, messages [][]byte, opts ...types.ProduceOption) error {
	return p.engine.ProduceBatch(ctx, dest, messages, opts...)
}
