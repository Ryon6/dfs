package logger

import (
	"time"

	"go.uber.org/zap"
)

// LogConfig 日志配置
type LogConfig struct {
	Level             string            `mapstructure:"level"`             // 日志级别，例如 "debug", "info", "warn", "error", "fatal"
	OutputPaths       []string          `mapstructure:"outputPaths"`       // 日志输出路径，例如 ["stdout", "/var/log/app.log"]
	ErrorOutputPaths  []string          `mapstructure:"errorOutputPaths"`  // 错误日志输出路径，例如 ["stderr", "/var/log/app-error.log"]
	Encoding          string            `mapstructure:"encoding"`          // 日志编码，例如 "json", "console"
	DevelopmentMode   bool              `mapstructure:"development_mode"`  // 是否使用开发模式日志配置（会覆盖上面的一些精细配置）
	DisableCaller     bool              `mapstructure:"disableCaller"`     // 是否禁用调用者信息
	DisableStacktrace bool              `mapstructure:"disableStacktrace"` // 是否禁用堆栈跟踪
	SlowThreshold     time.Duration     `mapstructure:"slowThreshold"`     // 慢查询阈值，单位毫秒
	Rotation          LogRotationConfig `mapstructure:"rotation"`          // 增加轮转配置
}

// LogRotationConfig 日志轮转配置
type LogRotationConfig struct {
	MaxSize    int  `mapstructure:"maxSize"`    // 日志文件最大大小，单位MB
	MaxBackups int  `mapstructure:"maxBackups"` // 最大保留的旧日志文件数量
	MaxAge     int  `mapstructure:"maxAge"`     // 旧日志文件保留时间，单位天
	Compress   bool `mapstructure:"compress"`   // 是否压缩旧日志文件
}

func DefaultConfig() LogConfig {
	return LogConfig{
		Level:             "info",
		OutputPaths:       []string{"stdout", "app.log"},
		Encoding:          "console",
		DisableCaller:     true,
		DisableStacktrace: true,
		Rotation: LogRotationConfig{
			MaxSize:    100,  // 100MB
			MaxBackups: 3,    // 保留3个旧日志文件
			MaxAge:     7,    // 旧日志文件保留7天
			Compress:   true, // 启用压缩
		},
	}
}

// Logger 定义了应用程序中所有日志记录器应遵循的接口。
type Logger interface {
	Debug(msg string, fields ...zap.Field) // Debug 记录调试级别的日志。
	Info(msg string, fields ...zap.Field)  // Info 记录信息级别的日志。
	Warn(msg string, fields ...zap.Field)  // Warn 记录警告级别的日志。
	Error(msg string, fields ...zap.Field) // Error 记录错误级别的日志。
	Fatal(msg string, fields ...zap.Field) // Fatal 记录致命错误级别的日志，并随后调用 os.Exit(1)。
	Panic(msg string, fields ...zap.Field) // Panic 记录紧急错误级别的日志，并随后调用 panic()。
	With(fields ...zap.Field) Logger       // With 返回一个新的 Logger 实例，该实例会将其所有条目附加上下文字段。
	Sync() error                           // Sync 确保所有缓冲的日志都被写入。
}

// 日志字段
func String(key string, value string) zap.Field          { return zap.String(key, value) }
func Uint(key string, value uint) zap.Field              { return zap.Uint(key, value) }
func Int(key string, value int) zap.Field                { return zap.Int(key, value) }
func Int64s(key string, value []int64) zap.Field         { return zap.Int64s(key, value) }
func Uint32(key string, value uint32) zap.Field          { return zap.Uint32(key, value) }
func Int32(key string, value int32) zap.Field            { return zap.Int32(key, value) }
func Uint64(key string, value uint64) zap.Field          { return zap.Uint64(key, value) }
func Int64(key string, value int64) zap.Field            { return zap.Int64(key, value) }
func Float32(key string, value float32) zap.Field        { return zap.Float32(key, value) }
func Float64(key string, value float64) zap.Field        { return zap.Float64(key, value) }
func Bool(key string, value bool) zap.Field              { return zap.Bool(key, value) }
func Time(key string, value time.Time) zap.Field         { return zap.Time(key, value) }
func Duration(key string, value time.Duration) zap.Field { return zap.Duration(key, value) }
func Error(err error) zap.Field                          { return zap.Error(err) }
func Any(key string, value interface{}) zap.Field        { return zap.Any(key, value) }
