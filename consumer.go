package kafka

import (
	"time"

	"github.com/gomooth/mq/types"
)

// NewConsumer 创建消费者服务实例（brokers 经 WithBrokers 注入，构造面
// 与其他引擎归一：opts-only）。
func NewConsumer(opts ...ConsumerOption) types.IConsumeServer {
	cfg := consumerConfig{
		timeout:  5 * time.Second,
		maxRetry: 3,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return newConsumerEngine(cfg.brokers, &cfg)
}
