package consumer

import (
	"encoding/json"
	"time"

	"github.com/IBM/sarama"
	kafka_message "github.com/heebin2/consumer/pkg/kafka/message"
)

// MessageHandler 는 메시지 하나를 처리하는 함수다.
// 반환한 Context 의 커밋 여부(IsCommit)에 따라 오프셋 커밋이 결정된다.
type MessageHandler func(Context) Context

// Context 는 소비한 메시지에 대한 처리 컨텍스트다.
type Context interface {
	// Bind 는 메시지 본문(JSON)을 i 에 역직렬화한다.
	Bind(i any) error
	// Raw 는 원본 메시지를 돌려준다.
	Raw() kafka_message.Message
	// Key 는 메시지 키를 돌려준다.
	Key() string
	// Topic 은 메시지 토픽을 돌려준다.
	Topic() string
	// Partition 은 메시지 파티션을 돌려준다.
	Partition() int32
	// Offset 은 메시지 오프셋을 돌려준다.
	Offset() int64
	// Header 는 key 에 해당하는 헤더 값을 돌려준다.
	Header(key string) string
	// Commit 은 이 메시지를 커밋 대상으로 표시하고 자신을 돌려준다.
	Commit() Context
	// UnCommit 은 커밋 표시를 해제하고 자신을 돌려준다(재전송 유발).
	UnCommit() Context
	// Error 는 컨텍스트에 설정된 에러(종료 시 ErrClosedConsumer 등)를 돌려준다.
	Error() error
	// String 은 메시지의 JSON 표현을 돌려준다.
	String() string
	// Since 는 t 이후 경과 시간을 돌려준다.
	Since(t time.Time) time.Duration
	// IsCommit 은 커밋 표시 여부를 돌려준다.
	IsCommit() bool
}

var _ Context = (*contextImpl)(nil)

type contextImpl struct {
	isCommit bool
	err      error
	message  kafka_message.Message
}

// NewContext 는 sarama 메시지로부터 Context 를 만든다.
// nil 메시지이면 종료 컨텍스트(ErrClosedConsumer)를 돌려준다.
func NewContext(kafkaMessage *sarama.ConsumerMessage) Context {
	if kafkaMessage == nil {
		return &contextImpl{err: ErrClosedConsumer}
	}

	return &contextImpl{
		isCommit: false,
		err:      nil,
		message:  kafka_message.NewMessage(kafkaMessage),
	}
}

func (c *contextImpl) Bind(i any) error {
	if c.err != nil {
		return c.err
	}
	if err := json.Unmarshal([]byte(c.message.Value), i); err != nil {
		return ErrInvalidJsonFormat
	}
	return nil
}

func (c *contextImpl) Raw() kafka_message.Message { return c.message }
func (c *contextImpl) Key() string                { return c.message.Key }
func (c *contextImpl) Topic() string              { return c.message.Topic }
func (c *contextImpl) Partition() int32           { return c.message.Partition }
func (c *contextImpl) Offset() int64              { return c.message.Offset }

func (c *contextImpl) Header(key string) string {
	for _, h := range c.message.Header {
		if string(h.Key) == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c *contextImpl) Commit() Context   { c.isCommit = true; return c }
func (c *contextImpl) UnCommit() Context { c.isCommit = false; return c }
func (c *contextImpl) Error() error      { return c.err }

func (c *contextImpl) String() string {
	ret, _ := json.Marshal(c.message)
	return string(ret)
}

func (c *contextImpl) Since(t time.Time) time.Duration { return time.Since(t) }
func (c *contextImpl) IsCommit() bool                  { return c.isCommit }
