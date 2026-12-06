package internal

import (
	"fmt"
	"log/slog"
	"sync"

	"github.com/IBM/sarama"
)

var saramaLoggerOnce sync.Once

// saramaLoggerDefault 包初始化时捕获 sarama 原生日志器，作复位基准
// （包变量初始化晚于被导入的 sarama 包，捕获的是未注入的原值）。
var saramaLoggerDefault = sarama.Logger

// InitSaramaLogger 初始化 sarama 全局日志器（仅首次调用生效）。
// Consumer 和 Producer 的构造函数都应调用此函数。
func InitSaramaLogger(l *slog.Logger) {
	saramaLoggerOnce.Do(func() {
		sarama.Logger = &saramaLogAdapter{l: l}
	})
}

// ResetSaramaLoggerForTest 复位 InitSaramaLogger 的 Once 与 sarama 全局
// 日志器（测试专用：count=2 复跑幂等——Once 单发使第二轮注入被拒，输出仍
// 写往首轮 buf，断言空缓冲假红；先例 mq/logutil.ResetEmitForTest）。
// 生产路径零调用，语义零变化。
func ResetSaramaLoggerForTest() {
	saramaLoggerOnce = sync.Once{}
	sarama.Logger = saramaLoggerDefault
}

// saramaLogAdapter 适配 slog.Logger 到 sarama.StdLogger 接口
type saramaLogAdapter struct {
	l *slog.Logger
}

func (a *saramaLogAdapter) Print(v ...interface{}) {
	a.l.Debug(fmt.Sprintf("[sarama] %v", v...), "component", "kafka")
}

func (a *saramaLogAdapter) Printf(format string, v ...interface{}) {
	a.l.Debug(fmt.Sprintf("[sarama] "+format, v...), "component", "kafka")
}

func (a *saramaLogAdapter) Println(v ...interface{}) {
	a.l.Debug(fmt.Sprintf("[sarama] %v", v...), "component", "kafka")
}
