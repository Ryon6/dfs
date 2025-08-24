package logger

import (
	"fmt"
	"io"
	"log"

	"github.com/hashicorp/go-hclog"
	"go.uber.org/zap"
)

// hclogAdapter 实现了 hclog.Logger 接口，并将日志记录委托给我们自定义的 Logger。
type hclogAdapter struct {
	logger Logger
}

// NewHCLogAdapter 创建一个新的 hclog 适配器。
func NewHCLogAdapter(logger Logger) hclog.Logger {
	return &hclogAdapter{logger: logger}
}

func (l *hclogAdapter) Log(level hclog.Level, msg string, args ...interface{}) {
	fields := l.argsToZapFields(args)
	switch level {
	case hclog.Trace, hclog.Debug:
		l.logger.Debug(msg, fields...)
	case hclog.Info:
		l.logger.Info(msg, fields...)
	case hclog.Warn:
		l.logger.Warn(msg, fields...)
	case hclog.Error:
		l.logger.Error(msg, fields...)
	}
}

func (l *hclogAdapter) Emit(level hclog.Level, msg string, args ...interface{}) {
	l.Log(level, msg, args...)
}

func (l *hclogAdapter) Trace(msg string, args ...interface{}) {
	l.Log(hclog.Trace, msg, args...)
}

func (l *hclogAdapter) Debug(msg string, args ...interface{}) {
	l.Log(hclog.Debug, msg, args...)
}

func (l *hclogAdapter) Info(msg string, args ...interface{}) {
	l.Log(hclog.Info, msg, args...)
}

func (l *hclogAdapter) Warn(msg string, args ...interface{}) {
	l.Log(hclog.Warn, msg, args...)
}

func (l *hclogAdapter) Error(msg string, args ...interface{}) {
	l.Log(hclog.Error, msg, args...)
}

func (l *hclogAdapter) IsTrace() bool { return true }
func (l *hclogAdapter) IsDebug() bool { return true }
func (l *hclogAdapter) IsInfo() bool  { return true }
func (l *hclogAdapter) IsWarn() bool  { return true }
func (l *hclogAdapter) IsError() bool { return true }

func (l *hclogAdapter) ImpliedArgs() []interface{} {
	return []interface{}{}
}

func (l *hclogAdapter) With(args ...interface{}) hclog.Logger {
	return &hclogAdapter{logger: l.logger.With(l.argsToZapFields(args)...)}
}

func (l *hclogAdapter) Name() string {
	return ""
}

func (l *hclogAdapter) Named(name string) hclog.Logger {
	return &hclogAdapter{logger: l.logger.With(zap.String("name", name))}
}

func (l *hclogAdapter) ResetNamed(name string) hclog.Logger {
	return l.Named(name)
}

func (l *hclogAdapter) SetLevel(level hclog.Level) {}

func (l *hclogAdapter) StandardLogger(opts *hclog.StandardLoggerOptions) *log.Logger {
	return nil
}

func (l *hclogAdapter) GetLevel() hclog.Level {
	return hclog.Info
}

func (l *hclogAdapter) StandardWriter(opts *hclog.StandardLoggerOptions) io.Writer {
	return nil
}

func (l *hclogAdapter) argsToZapFields(args []interface{}) []zap.Field {
	fields := make([]zap.Field, 0, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		if i+1 >= len(args) {
			break
		}
		key, ok := args[i].(string)
		if !ok {
			key = fmt.Sprintf("arg%d", i)
		}
		fields = append(fields, zap.Any(key, args[i+1]))
	}
	return fields
}
