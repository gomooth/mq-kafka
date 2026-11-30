package kafka

import (
	"context"
	"time"

	"github.com/gomooth/mq/types"
)

// ProducerConfig kafka 生产者装配参数。
type ProducerConfig struct {
	Addrs []string
}

// NewProducer 创建生产者实例（空 Addrs 时 engine 启动报错——此处保构造宽松以兼容
// sarama mock 测试形态；装配侧守门由模板 mqhelper 的 engine 显式必填承担）。
func NewProducer(cfg ProducerConfig, opts ...ProducerOption) types.IProducer {
	pc := producerConfig{
		timeout: 5 * time.Second,
	}
	for _, opt := range opts {
		opt(&pc)
	}

	engine := newProducerEngine(cfg.Addrs, &pc)
	return &producerImpl{engine: engine}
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
