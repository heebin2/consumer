// Package producer 는 간단한 Kafka SyncProducer 래퍼다.
//
// 본 프로젝트의 주 목적은 consumer 예제이지만, end-to-end 실행/테스트를 위해
// 테스트 메시지를 발행할 수 있도록 producer 도 함께 제공한다.
// 참고 프로젝트(lg-go-lib/pkg/kafka/producer)의 구조를 미러링한다.
package producer

import (
	"time"

	"github.com/IBM/sarama"
	"github.com/go-playground/validator/v10"
)

const (
	// DefaultBatchSize 는 기본 배치 메시지 수다.
	DefaultBatchSize = 10
	// DefaultBatchTime 는 기본 배치 플러시 주기다.
	DefaultBatchTime = 1 * time.Second
)

// Config 는 Kafka producer 설정이다.
type Config struct {
	Brokers   []string      `yaml:"brokers" validate:"required,min=1"`
	BatchSize int           `yaml:"batchSize"`
	BatchTime time.Duration `yaml:"batchTime"`
}

// Valid 는 설정 유효성을 검증한다.
func (c Config) Valid() error {
	return validator.New().Struct(c)
}

// Sarama 는 본 설정으로부터 *sarama.Config 를 생성/검증해 돌려준다.
func (c Config) Sarama() (*sarama.Config, error) {
	cfg := sarama.NewConfig()
	cfg.Producer.Partitioner = sarama.NewRandomPartitioner
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Return.Successes = true

	batchSize := c.BatchSize
	if batchSize == 0 {
		batchSize = DefaultBatchSize
	}
	batchTime := c.BatchTime
	if batchTime == 0 {
		batchTime = DefaultBatchTime
	}

	cfg.Producer.Flush.Messages = batchSize
	cfg.Producer.Flush.Frequency = batchTime

	return cfg, cfg.Validate()
}
