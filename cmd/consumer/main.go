// Command consumer 는 여러 Kafka 토픽을 원하는 워커 수만큼 병렬로 소비하는 예시다.
//
// 실행 전 환경변수 APP_PHASE 로 phase 를 지정한다(local|dev). 기본은 local.
//
//	APP_PHASE=local go run ./cmd/consumer
package main

import (
	"time"

	"github.com/heebin2/consumer/internal/app"
	"github.com/heebin2/consumer/internal/config"
	"github.com/heebin2/consumer/pkg/log"
	"github.com/heebin2/consumer/pkg/phase"
	"github.com/pkg/errors"
)

func main() {
	// 타임존을 Asia/Seoul 로 설정(참고 프로젝트 관례).
	if loc, err := time.LoadLocation("Asia/Seoul"); err == nil {
		time.Local = loc
	}

	appPhase := phase.Get()
	if appPhase == phase.None {
		appPhase = phase.Local
	}

	cfg, err := config.Read(appPhase)
	if err != nil {
		log.Panicf("%+v", errors.Wrap(err, "config read failed"))
	}

	log.Init(cfg.Log)
	log.Infof("starting in phase=%s", appPhase)

	application, err := app.New(cfg)
	if err != nil {
		log.Panicf("%+v", errors.Wrap(err, "app init failed"))
	}

	if err := application.Run(); err != nil {
		log.Panicf("%+v", errors.Wrap(err, "app run failed"))
	}
}
