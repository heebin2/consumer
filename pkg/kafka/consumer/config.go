package consumer

import (
	"fmt"
	"os"
	"runtime"

	"github.com/IBM/sarama"
	"github.com/go-playground/validator/v10"
	"github.com/pkg/errors"
)

const (
	// DefaultKafkaVersion 는 sarama 에 넘길 기본 Kafka 프로토콜 버전이다.
	DefaultKafkaVersion = "2.1.1"
	// DefaultQueueSize 는 각 워커의 작업 큐(채널) 버퍼 크기 기본값이다.
	DefaultQueueSize = 256
	// ClientIDFormat 는 sarama ClientID 포맷이다: prefix-hostname-pid.
	ClientIDFormat = "consumer-client-%s-%d"
)

// Config 는 Kafka consumer 설정이다.
type Config struct {
	// Brokers 는 Kafka 브로커 주소 목록이다.
	Brokers []string `yaml:"brokers" validate:"required,min=1"`
	// ConsumerGroup 은 컨슈머 그룹 ID 다.
	ConsumerGroup string `yaml:"consumerGroup" validate:"required"`
	// OffsetPolicy 는 최초 오프셋 정책이다: "earliest" 또는 "latest"(기본).
	OffsetPolicy string `yaml:"offsetPolicy"`
	// Workers 는 메시지를 처리하는 워커 goroutine 개수다.
	// 0 이하이면 runtime.NumCPU() 를 사용한다.
	//
	// 기존 참고 라이브러리는 병렬성이 파티션 수에 종속되지만, 본 라이브러리는
	// 이 값으로 처리 동시성을 명시적으로 제어한다. 메시지는 (topic, partition)
	// 기준으로 특정 워커에 고정 라우팅되므로 파티션 단위 순서는 보장된다.
	Workers int `yaml:"workers"`
	// QueueSize 는 워커별 작업 큐 버퍼 크기다. 0 이하이면 DefaultQueueSize.
	QueueSize int `yaml:"queueSize"`
	// KafkaVersion 은 sarama 에 넘길 Kafka 프로토콜 버전이다. 비어 있으면 DefaultKafkaVersion.
	KafkaVersion string `yaml:"kafkaVersion"`
	// Interceptors 는 sarama consumer interceptor 목록이다(선택).
	Interceptors []sarama.ConsumerInterceptor `yaml:"-" json:"-"`
}

// Valid 는 설정 유효성을 검증한다.
func (c Config) Valid() error {
	return validator.New().Struct(c)
}

// workers 는 실제 사용할 워커 개수를 돌려준다(기본값 적용).
func (c Config) workers() int {
	if c.Workers > 0 {
		return c.Workers
	}
	return runtime.NumCPU()
}

// queueSize 는 실제 사용할 워커 큐 크기를 돌려준다(기본값 적용).
func (c Config) queueSize() int {
	if c.QueueSize > 0 {
		return c.QueueSize
	}
	return DefaultQueueSize
}

// version 은 실제 사용할 Kafka 프로토콜 버전 문자열을 돌려준다.
func (c Config) version() string {
	if c.KafkaVersion != "" {
		return c.KafkaVersion
	}
	return DefaultKafkaVersion
}

// Sarama 는 본 설정으로부터 *sarama.Config 를 생성/검증해 돌려준다.
func (c Config) Sarama() (*sarama.Config, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return nil, errors.Wrap(err, "host name read failed")
	}

	version, err := sarama.ParseKafkaVersion(c.version())
	if err != nil {
		return nil, errors.Wrapf(err, "parsing kafka version failed %s", c.version())
	}

	cfg := sarama.NewConfig()
	cfg.ClientID = fmt.Sprintf(ClientIDFormat, hostname, os.Getpid())
	cfg.Consumer.Interceptors = c.Interceptors
	cfg.Version = version
	cfg.Consumer.Return.Errors = true

	if c.OffsetPolicy == "earliest" || c.OffsetPolicy == "earlist" {
		cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	} else {
		cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	}

	return cfg, cfg.Validate()
}
