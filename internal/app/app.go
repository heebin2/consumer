// Package app 은 pkg 라이브러리를 사용해 여러 토픽을 소비하는 예시 애플리케이션이다.
//
// 이 패키지가 곧 "pkg 를 어떻게 쓰는가" 에 대한 예시다:
//  1. consumer.NewConsumer(cfg) 로 컨슈머 생성
//  2. Consume(topic, handler) 로 토픽별 핸들러 등록 (여러 개 = 멀티 토픽)
//  3. Open() 으로 백그라운드 소비 시작 (Config.Workers 개의 워커로 병렬 처리)
//  4. terminate.GracefullyShutdown() 으로 종료 시그널 대기
//  5. Close() 로 우아하게 종료
package app

import (
	"github.com/heebin2/consumer/internal/app/handler"
	"github.com/heebin2/consumer/internal/config"
	"github.com/heebin2/consumer/pkg/kafka/consumer"
	"github.com/heebin2/consumer/pkg/log"
	"github.com/heebin2/consumer/pkg/terminate"
	"github.com/pkg/errors"
)

// App 은 예시 소비 애플리케이션이다.
type App struct {
	cfg      config.Config
	consumer consumer.Consumer
}

// New 는 설정으로부터 App 을 구성한다. 컨슈머를 만들고 토픽별 핸들러를 등록한다.
func New(cfg config.Config) (*App, error) {
	kafkaConsumer, err := consumer.NewConsumer(cfg.Consumer)
	if err != nil {
		return nil, errors.Wrap(err, "new consumer failed")
	}

	h := handler.New()

	// 여러 토픽을 등록한다. 각 토픽은 서로 다른 핸들러로 처리된다.
	registrations := []struct {
		topic   string
		handler consumer.MessageHandler
	}{
		{cfg.Topics.Order, h.Order},
		{cfg.Topics.Payment, h.Payment},
		{cfg.Topics.Shipment, h.Shipment},
	}
	for _, r := range registrations {
		if err := kafkaConsumer.Consume(r.topic, r.handler); err != nil {
			return nil, errors.Wrapf(err, "register handler for topic %s failed", r.topic)
		}
	}

	return &App{cfg: cfg, consumer: kafkaConsumer}, nil
}

// Run 은 소비를 시작하고 종료 시그널까지 블로킹한 뒤 우아하게 종료한다.
func (a *App) Run() error {
	if err := a.consumer.Open(); err != nil {
		return errors.Wrap(err, "consumer open failed")
	}

	log.Infof("[%s] consuming topics=%v with %d workers. press Ctrl+C to stop.",
		a.cfg.App.Name,
		[]string{a.cfg.Topics.Order, a.cfg.Topics.Payment, a.cfg.Topics.Shipment},
		a.cfg.Consumer.Workers)

	sig := terminate.GracefullyShutdown()
	log.Infof("received signal %s, shutting down...", sig)

	if err := a.consumer.Close(); err != nil {
		return errors.Wrap(err, "consumer close failed")
	}
	log.Info("shutdown complete")
	return nil
}
