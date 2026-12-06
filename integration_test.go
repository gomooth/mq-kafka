package kafka

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gomooth/mq/types"
	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// kafkaBrokerAddrs 集成档地址：TEST_KAFKA_BROKERS 可覆盖，缺省本地标准端口。
func kafkaBrokerAddrs() []string {
	if a := os.Getenv("TEST_KAFKA_BROKERS"); a != "" {
		return []string{a}
	}
	return []string{"127.0.0.1:9092"}
}

// dialProbe 连接探测：本地 broker 不可达时跳过（手动触发档——
// 本地起 kafka 后 go test -run Integration）。
func dialProbe(t *testing.T) {
	t.Helper()
	probe, err := NewProducer(ProducerConfig{Addrs: kafkaBrokerAddrs()})
	if err != nil {
		t.Skipf("kafka broker 不可达，跳过集成用例: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := probe.Start(ctx); err != nil {
		t.Skipf("本地 kafka 不可达，跳过集成用例: %v", err)
	}
	_ = probe.Shutdown(ctx)
}

// ensureTopic 显式预创建主题（broker 关闭 auto.create.topics.enable 时，
// 向新主题的就绪门投递会被 UNKNOWN_TOPIC 拒——预创建使集成用例不依赖
// broker 的自动建题策略；已存在视为成功，幂等）。
func ensureTopic(t *testing.T, topic string) {
	t.Helper()

	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_8_0_0
	admin, err := sarama.NewClusterAdmin(kafkaBrokerAddrs(), cfg)
	require.NoError(t, err)
	defer admin.Close()

	if err := admin.CreateTopic(topic, &sarama.TopicDetail{
		NumPartitions:     1,
		ReplicationFactor: 1,
	}, false); err != nil {
		// 已存在（TopicAlreadyExists）视为成功
		require.Contains(t, err.Error(), "already exists", "建题失败应仅为已存在: %v", err)
	}
}

// TestIntegration_KafkaExactDelivery 真引擎计数断言：正常消息恰好各投
// 一次；毒丸消息耗尽后经失败回调安置（offset 提交，后续消息继续）。
func TestIntegration_KafkaExactDelivery(t *testing.T) {
	dialProbe(t)

	topic := fmt.Sprintf("it-kafka-%d", time.Now().UnixNano())
	group := topic + "-g"

	var normalCalls atomic.Int32    // 正常消息（m-0/m-1/m-2）的 handler 调用数
	var poisonAttempts atomic.Int32 // 毒丸消息的 handler 调用数（含重试）
	var failedMu sync.Mutex
	var failedRecords []types.Message // 毒丸安置记录（失败回调）

	svr, err := NewEngine(EngineConfig{
		Addrs: kafkaBrokerAddrs(),
		FailedHandler: func(_ context.Context, msg types.Message, _ error) {
			failedMu.Lock()
			defer failedMu.Unlock()
			failedRecords = append(failedRecords, msg)
		},
	})
	require.NoError(t, err)
	require.NoError(t, svr.Register(topic,
		types.FuncHandler(func(ctx context.Context, msg types.Message) error {
			switch string(msg.Data) {
			case "poison":
				poisonAttempts.Add(1)
				return fmt.Errorf("always fail")
			default:
				normalCalls.Add(1)
				return nil
			}
		}),
		types.WithGroup(group),
	))

	ensureTopic(t, topic)

	ctx := context.Background()
	require.NoError(t, svr.Start(ctx))

	producer, err := NewProducer(ProducerConfig{Addrs: kafkaBrokerAddrs()})
	require.NoError(t, err)
	require.NoError(t, producer.Start(ctx))

	// 就绪门：轮投直至首条被消费（= 消费组完成 partition 发现与
	// rebalance——直接发布正式消息会抢在发现窗口前）。轮投必要性：组
	// 初始位移取 newest，rebalance 晚于某条落位时该条被跳过——单投在
	// 慢 rebalance 环境下恒超时（broker 关闭 auto.create 的本机形态实证）
	deadline := time.Now().Add(60 * time.Second)
	for normalCalls.Load() < 1 && time.Now().Before(deadline) {
		require.NoError(t, producer.Produce(ctx, topic, []byte("m-0")))
		time.Sleep(200 * time.Millisecond)
	}
	require.GreaterOrEqual(t, normalCalls.Load(), int32(1), "就绪消息应被消费（消费组就绪）")
	normalCalls.Store(0)

	// 正式消息：2 正常 + 1 毒丸
	require.NoError(t, producer.Produce(ctx, topic, []byte("m-1")))
	require.NoError(t, producer.Produce(ctx, topic, []byte("poison")))
	require.NoError(t, producer.Produce(ctx, topic, []byte("m-2")))
	require.NoError(t, producer.Shutdown(ctx))

	// 等全部落定：正常消息 2 条 + 毒丸安置 1 条
	deadline = time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		failedMu.Lock()
		n := len(failedRecords)
		failedMu.Unlock()
		if normalCalls.Load() >= 2 && n >= 1 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = svr.Shutdown(shutdownCtx)

	// 稳定窗：安置与提交完成后不应再有投递
	time.Sleep(3 * time.Second)

	failedMu.Lock()
	failedCount := len(failedRecords)
	failedMu.Unlock()

	assert.Equal(t, int32(2), normalCalls.Load(), "正常消息应恰好各一次（不多不少）")
	assert.GreaterOrEqual(t, poisonAttempts.Load(), int32(1), "毒丸消息应被处理（含重试）")
	assert.Equal(t, 1, failedCount, "毒丸消息应恰好安置一次（失败回调）")
}
