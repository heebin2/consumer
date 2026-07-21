// Package message 는 Kafka 메시지의 값 타입 표현과 표준 봉투(Packet)를 정의한다.
//
// 참고 프로젝트(lg-go-lib/pkg/kafka/message)의 구조를 그대로 미러링한다.
package message

import (
	"time"

	"github.com/IBM/sarama"
)

// Message 는 sarama.ConsumerMessage 를 값 타입으로 감싼 것이다.
// consumer / producer 양쪽에서 공용으로 사용한다.
type Message struct {
	Topic     string
	Header    []*sarama.RecordHeader
	Key       string
	Value     string
	Partition int32
	Offset    int64
	Metadata  any
	Timestamp time.Time
}

// NewMessage 는 sarama 소비 메시지로부터 Message 를 만든다.
func NewMessage(consumerMessage *sarama.ConsumerMessage) Message {
	return Message{
		Topic:     consumerMessage.Topic,
		Header:    consumerMessage.Headers,
		Key:       string(consumerMessage.Key),
		Value:     string(consumerMessage.Value),
		Partition: consumerMessage.Partition,
		Offset:    consumerMessage.Offset,
		Timestamp: consumerMessage.Timestamp,
	}
}

// ProduceMessage 는 Message 를 sarama 발행 메시지로 변환한다.
func (m Message) ProduceMessage() *sarama.ProducerMessage {
	return &sarama.ProducerMessage{
		Topic:     m.Topic,
		Key:       sarama.StringEncoder(m.Key),
		Value:     sarama.StringEncoder(m.Value),
		Headers:   m.headers(),
		Metadata:  m.Metadata,
		Offset:    m.Offset,
		Partition: m.Partition,
		Timestamp: m.Timestamp,
	}
}

func (m Message) headers() []sarama.RecordHeader {
	ret := make([]sarama.RecordHeader, 0, len(m.Header))
	for _, v := range m.Header {
		ret = append(ret, *v)
	}
	return ret
}
