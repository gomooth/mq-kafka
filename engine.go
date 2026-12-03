package kafka

import (
	"errors"

	"github.com/gomooth/mq"
)

// EngineConfig kafka 消费引擎的装配参数（模板 engines.go wiring 用，
// 将模板侧构造逻辑内聚为驱动自带的静态构造面）。
type EngineConfig struct {
	Addrs         []string
	FailedHandler mq.FailedHandlerFunc // nil 合法：不接失败回调
}

// errEmptyEngineAddrs EngineConfig.Addrs 为空（模板「未配置报错不静默」纪律）。
var errEmptyEngineAddrs = errors.New("kafka engine addrs not configured")

// NewEngine 按 EngineConfig 构造消费引擎（懒连接；空 Addrs 返回 error，不静默）。
func NewEngine(cfg EngineConfig) (mq.IConsumeServer, error) {
	if len(cfg.Addrs) == 0 {
		return nil, errEmptyEngineAddrs
	}

	opts := []ConsumerOption{WithBrokers(cfg.Addrs)}
	if cfg.FailedHandler != nil {
		opts = append(opts, WithFailedHandler(cfg.FailedHandler))
	}

	return NewConsumer(opts...), nil
}
