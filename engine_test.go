package kafka

import (
	"context"

	"github.com/gomooth/mq/types"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNewEngine 空 Addrs 返回 error（模板「未配置报错不静默」纪律）。
func TestNewEngine(t *testing.T) {
	_, err := NewEngine(EngineConfig{})
	assert.Error(t, err, "空 Addrs 应返回 error")
}

// TestNewEngineValid Addrs 就位时返回可用 IConsumeServer（懒连接构造，
// Register/Count 契约行为级验证；连接与消费链路由既有引擎测试覆盖）。
func TestNewEngineValid(t *testing.T) {
	svr, err := NewEngine(EngineConfig{Addrs: []string{"127.0.0.1:9092"}})
	require.NoError(t, err)
	require.NotNil(t, svr)

	assert.Equal(t, uint(0), svr.Count())
}

// ---------------------------------------------------------------------------
// 构造面归一：NewConsumer opts-only + NewProducer 构造校验 + maxRetry 缺省
// ---------------------------------------------------------------------------

// TestNewProducer_EmptyAddrsError 空 Addrs 构造即报错（不静默延迟到启动）
func TestNewProducer_EmptyAddrsError(t *testing.T) {
	_, err := NewProducer(ProducerConfig{})
	assert.Error(t, err, "空 Addrs 应构造报错")
	assert.Contains(t, err.Error(), "addrs")
}

// TestNewConsumer_WithBrokersForm opts-only 形态构造（brokers 经 WithBrokers 注入引擎）
func TestNewConsumer_WithBrokersForm(t *testing.T) {
	eng := NewConsumer(WithBrokers([]string{"broker1:9092", "broker2:9092"})).(*consumerEngine)
	assert.Equal(t, []string{"broker1:9092", "broker2:9092"}, eng.brokers)
}

// TestConsumer_MaxRetryDefault 构造缺省 maxRetry=3（对齐四引擎；显式 0 不被吞）
func TestConsumer_MaxRetryDefault(t *testing.T) {
	eng := NewConsumer(WithBrokers([]string{"b:9092"}),
		WithConsumer("g1", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		}), "orders"),
	).(*consumerEngine)
	assert.Equal(t, 3, eng.config.maxRetry, "不设置时应缺省 3")

	eng2 := NewConsumer(WithBrokers([]string{"b:9092"}), WithMaxRetry(0),
		WithConsumer("g1", types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			return nil
		}), "orders"),
	).(*consumerEngine)
	assert.Equal(t, 0, eng2.config.maxRetry, "WithMaxRetry(0) 显式不重试不被缺省吞掉")
}
