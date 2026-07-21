// Package terminate 는 프로세스의 우아한 종료(graceful shutdown)를 돕는다.
//
// 참고 프로젝트(lg-go-lib/pkg/terminate)와 동일한 API 를 제공한다.
package terminate

import (
	"os"
	"os/signal"
	"syscall"
	"time"
)

// GracefullyShutdown 은 SIGINT/SIGTERM 을 받을 때까지 블로킹하고,
// 수신한 시그널을 돌려준다. 워커(consumer) main 에서 종료 대기용으로 사용한다.
func GracefullyShutdown() os.Signal {
	signals := make(chan os.Signal, 1)
	defer close(signals)

	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	return <-signals
}

// Timeout 은 dur 만큼 대기한 뒤 "timeout" 을 돌려준다.
// select 문에서 종료 작업과 경쟁시키는 용도로 쓴다.
func Timeout(dur time.Duration) string {
	<-time.NewTimer(dur).C
	return "timeout"
}
