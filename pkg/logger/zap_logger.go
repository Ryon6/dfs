package logger

import (
	"fmt"

	"os"
	"path/filepath"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

// zapLogger 是 Logger 接口的zap实现
type zapLogger struct {
	logger *zap.Logger
}

const (
	JSONEncoding    = "json"
	ConsoleEncoding = "console"
	Stdout          = "stdout"
	Stderr          = "stderr"
)

// NewLogger 是我们自定义Logger的构造函数
func NewLogger(cfg LogConfig) (Logger, error) {
	// 1. 设置日志级别
	atomicLevel := zap.NewAtomicLevel()
	if err := atomicLevel.UnmarshalText([]byte(cfg.Level)); err != nil {
		atomicLevel.SetLevel(zap.InfoLevel)
	}

	// 2. 设置编码器
	encoderConfig := zap.NewProductionEncoderConfig() // 使用预设的生产环境配置
	encoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	encoderConfig.EncodeLevel = zapcore.CapitalLevelEncoder

	var encoder zapcore.Encoder
	switch cfg.Encoding {
	case JSONEncoding:
		encoder = zapcore.NewJSONEncoder(encoderConfig)
	case ConsoleEncoding:
		encoder = zapcore.NewConsoleEncoder(encoderConfig)
	default:
		return nil, fmt.Errorf("invalid encoding: %s", cfg.Encoding)
	}

	// 3. 实现日志分流和写入

	// 创建一个处理所有级别日志的 Core
	allLogsWriter := getWriteSyncer(cfg.OutputPaths, cfg.Rotation)
	allLogsCore := zapcore.NewCore(encoder, allLogsWriter, atomicLevel)

	// 创建一个只处理 Error 及以上级别日志的 Core
	// LevelEnablerFunc 决定了哪些级别的日志可以被这个 Core 处理
	errorLevelEnabler := zap.LevelEnablerFunc(func(lvl zapcore.Level) bool {
		return lvl >= zapcore.ErrorLevel && atomicLevel.Enabled(lvl)
	})
	errorLogsWriter := getWriteSyncer(cfg.ErrorOutputPaths, cfg.Rotation)
	errorLogsCore := zapcore.NewCore(encoder, errorLogsWriter, errorLevelEnabler)

	// 使用 zapcore.NewTee 将两个 Core 合并
	// 这样，一条日志会同时尝试写入 allLogsCore 和 errorLogsCore
	// allLogsCore 会根据 atomicLevel 判断是否写入
	// errorLogsCore 会根据 errorLevelEnabler 判断是否写入
	core := zapcore.NewTee(allLogsCore, errorLogsCore)

	// 4. 构建Logger
	var options []zap.Option

	// 根据配置决定是否添加调用者信息
	if !cfg.DisableCaller {
		options = append(options, zap.AddCaller(), zap.AddCallerSkip(1))
	}

	// 根据配置决定是否添加堆栈跟踪
	if !cfg.DisableStacktrace {
		options = append(options, zap.AddStacktrace(zapcore.ErrorLevel))
	}

	logger := zap.New(core, options...)

	return &zapLogger{logger: logger}, nil
}

// getWriteSyncer 是一个辅助函数，用于创建支持多路径和轮转的 WriteSyncer
func getWriteSyncer(paths []string, rotationCfg LogRotationConfig) zapcore.WriteSyncer {
	syncers := make([]zapcore.WriteSyncer, 0, len(paths))
	for _, path := range paths {
		switch path {
		case Stdout:
			syncers = append(syncers, zapcore.AddSync(os.Stdout))
		case Stderr:
			syncers = append(syncers, zapcore.AddSync(os.Stderr))
		default:
			// 保证父目录存在
			if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
				panic(err)
			}

			// 文件输出，使用 lumberjack 进行轮转
			lumberjackLogger := &lumberjack.Logger{
				Filename:   path,
				MaxSize:    rotationCfg.MaxSize,
				MaxBackups: rotationCfg.MaxBackups,
				MaxAge:     rotationCfg.MaxAge,
				Compress:   rotationCfg.Compress,
			}
			syncers = append(syncers, zapcore.AddSync(lumberjackLogger))
		}
	}
	// zapcore.NewMultiWriteSyncer 可以将多个 WriteSyncer 合并为一个
	return zapcore.NewMultiWriteSyncer(syncers...)
}

// Info 实现 Logger 接口
func (l *zapLogger) Info(msg string, fields ...zap.Field) {
	l.logger.Info(msg, fields...)
}

// Debug 实现 Logger 接口
func (l *zapLogger) Debug(msg string, fields ...zap.Field) {
	l.logger.Debug(msg, fields...)
}

// Warn 实现 Logger 接口
func (l *zapLogger) Warn(msg string, fields ...zap.Field) {
	l.logger.Warn(msg, fields...)
}

// Error 实现 Logger 接口
func (l *zapLogger) Error(msg string, fields ...zap.Field) {
	l.logger.Error(msg, fields...)
}

// Fatal 实现 Logger 接口
func (l *zapLogger) Fatal(msg string, fields ...zap.Field) {
	l.logger.Fatal(msg, fields...)
}

// Panic 实现 Logger 接口
func (l *zapLogger) Panic(msg string, fields ...zap.Field) {
	l.logger.Panic(msg, fields...)
}

// With 实现 Logger 接口，这是优雅封装的关键
func (l *zapLogger) With(fields ...zap.Field) Logger {
	// 使用 zap 原生的 With 创建一个新的、带有上下文的 logger
	newZapLogger := l.logger.With(fields...)
	// 将新的 zap logger 包装回我们自己的 Logger 实现
	return &zapLogger{logger: newZapLogger}
}

// Sync 实现 Logger 接口
func (l *zapLogger) Sync() error {
	return l.logger.Sync()
}
