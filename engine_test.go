package kafka

import (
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
