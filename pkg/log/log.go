// Package log is a thin wrapper over the standard library log/slog.
//
// 참고 프로젝트(lg-go-lib/pkg/log)와 동일한 자유 함수 API(Info/Infof/Error/Errorf ...)를
// 제공하여 애플리케이션 코드가 구체적인 로깅 구현에 의존하지 않도록 한다.
// 여기서는 외부 의존성을 줄이기 위해 zerolog 대신 표준 log/slog 를 사용한다.
package log

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// Config 는 로거 설정이다.
type Config struct {
	// Level 은 최소 로그 레벨(debug, info, warn, error)이다. 비어 있으면 info.
	Level string `yaml:"level"`
	// JSON 이 true 면 JSON 핸들러를, 아니면 사람이 읽기 좋은 text 핸들러를 사용한다.
	JSON bool `yaml:"json"`
}

var logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

// Init 은 전역 로거를 설정한다. main 에서 한 번만 호출한다.
func Init(cfg Config) {
	level := parseLevel(cfg.Level)
	opts := &slog.HandlerOptions{Level: level}

	var handler slog.Handler
	if cfg.JSON {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	} else {
		handler = slog.NewTextHandler(os.Stdout, opts)
	}

	logger = slog.New(handler)
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// Debug 레벨 로그를 남긴다.
func Debug(args ...any) { logger.Debug(fmt.Sprint(args...)) }

// Info 레벨 로그를 남긴다.
func Info(args ...any) { logger.Info(fmt.Sprint(args...)) }

// Warn 레벨 로그를 남긴다.
func Warn(args ...any) { logger.Warn(fmt.Sprint(args...)) }

// Error 레벨 로그를 남긴다.
func Error(args ...any) { logger.Error(fmt.Sprint(args...)) }

// Debugf 는 포맷 문자열로 debug 로그를 남긴다.
func Debugf(format string, args ...any) { logger.Debug(fmt.Sprintf(format, args...)) }

// Infof 는 포맷 문자열로 info 로그를 남긴다.
func Infof(format string, args ...any) { logger.Info(fmt.Sprintf(format, args...)) }

// Warnf 는 포맷 문자열로 warn 로그를 남긴다.
func Warnf(format string, args ...any) { logger.Warn(fmt.Sprintf(format, args...)) }

// Errorf 는 포맷 문자열로 error 로그를 남긴다.
func Errorf(format string, args ...any) { logger.Error(fmt.Sprintf(format, args...)) }

// Fatalf 는 error 로그를 남긴 뒤 프로세스를 종료(exit 1)한다.
func Fatalf(format string, args ...any) {
	logger.Error(fmt.Sprintf(format, args...))
	os.Exit(1)
}

// Panicf 는 error 로그를 남긴 뒤 panic 을 일으킨다.
func Panicf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	logger.Error(msg)
	panic(msg)
}
