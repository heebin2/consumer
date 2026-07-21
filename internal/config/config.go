// Package config 는 예시 애플리케이션의 최상위 설정을 정의하고 로드한다.
//
// 참고 프로젝트(lg-sample-go/internal/config)와 동일하게 각 서브시스템의
// 라이브러리 Config 를 yaml 키 아래에 그대로 조합한다.
package config

import (
	"encoding/json"

	"github.com/go-playground/validator/v10"
	embedconfig "github.com/heebin2/consumer/config"
	"github.com/heebin2/consumer/pkg/kafka/consumer"
	"github.com/heebin2/consumer/pkg/kafka/producer"
	"github.com/heebin2/consumer/pkg/log"
	"github.com/heebin2/consumer/pkg/phase"
	"github.com/pkg/errors"
	"gopkg.in/yaml.v3"
)

// App 은 애플리케이션 메타 설정이다.
type App struct {
	Name string `yaml:"name" validate:"required"`
}

// Topics 는 소비할 토픽 이름 모음이다.
type Topics struct {
	Order    string `yaml:"order" validate:"required"`
	Payment  string `yaml:"payment" validate:"required"`
	Shipment string `yaml:"shipment" validate:"required"`
}

// Config 는 애플리케이션 전체 설정이다.
type Config struct {
	App      App             `yaml:"app"`
	Log      log.Config      `yaml:"log"`
	Consumer consumer.Config `yaml:"consumer"`
	Producer producer.Config `yaml:"producer"`
	Topics   Topics          `yaml:"topics"`
}

// String 은 설정의 JSON 표현을 돌려준다.
func (c Config) String() string {
	ret, _ := json.Marshal(c)
	return string(ret)
}

// Valid 는 설정 유효성을 검증한다.
func (c Config) Valid() error {
	return validator.New().Struct(c)
}

// Read 는 phase 에 해당하는 임베드 YAML 을 읽어 Config 로 언마샬한다.
func Read(appPhase phase.Phase) (Config, error) {
	ret := Config{}
	raw := embedconfig.Config(appPhase.String())
	if err := yaml.Unmarshal(raw, &ret); err != nil {
		return ret, errors.Wrapf(err, "yaml unmarshal failed: %s", string(raw))
	}
	if err := ret.Valid(); err != nil {
		return ret, errors.Wrap(err, "invalid config")
	}
	return ret, nil
}
