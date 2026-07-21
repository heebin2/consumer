package producer

import (
	"slices"

	"github.com/IBM/sarama"
	kafka_message "github.com/heebin2/consumer/pkg/kafka/message"
	"github.com/pkg/errors"
)

// Producer 는 Kafka producer 인터페이스다.
type Producer interface {
	Open() error
	IsExistTopic(checkTopics ...string) error
	Send(msgs ...kafka_message.Message) error
	Close() error
}

// NewProducer 는 설정을 검증하고 새 Producer 를 만든다.
func NewProducer(cfg Config) (Producer, error) {
	if err := cfg.Valid(); err != nil {
		return nil, errors.Wrap(err, "invalid producer config")
	}
	return &producer{cfg: cfg}, nil
}

type producer struct {
	cfg    Config
	conn   sarama.SyncProducer
	client sarama.Client
	topics []string
}

// Open 은 브로커에 연결하고 SyncProducer 를 생성한다.
func (p *producer) Open() error {
	saramaCfg, err := p.cfg.Sarama()
	if err != nil {
		return errors.Wrap(err, "invalid sarama config")
	}

	client, err := sarama.NewClient(p.cfg.Brokers, saramaCfg)
	if err != nil {
		return errors.Wrap(err, "new client failed")
	}
	p.client = client

	conn, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return errors.Wrap(err, "new sync producer failed")
	}
	p.conn = conn

	topics, err := p.client.Topics()
	if err != nil {
		return errors.Wrap(err, "get topics failed")
	}
	p.topics = topics

	return nil
}

// Close 는 producer 연결을 닫는다.
func (p *producer) Close() error {
	if p.conn == nil {
		return nil
	}
	return p.conn.Close()
}

// IsExistTopic 은 주어진 토픽들이 브로커에 존재하는지 검사한다.
func (p *producer) IsExistTopic(checkTopics ...string) error {
	for _, topic := range checkTopics {
		if slices.Index(p.topics, topic) < 0 {
			return errors.Errorf("topic not found [%s]", topic)
		}
	}
	return nil
}

// Send 는 메시지들을 배치로 발행한다.
func (p *producer) Send(msgs ...kafka_message.Message) error {
	produceMessages := make([]*sarama.ProducerMessage, 0, len(msgs))
	for _, msg := range msgs {
		produceMessages = append(produceMessages, msg.ProduceMessage())
	}
	return p.conn.SendMessages(produceMessages)
}
