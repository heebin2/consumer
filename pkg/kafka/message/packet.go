package message

import (
	"time"

	"github.com/google/uuid"
)

// TimeFormat 은 Packet 헤더의 시각 포맷이다.
const TimeFormat = "2006-01-02T15:04:05"

// PacketHeader 는 모든 메시지에 공통으로 붙는 헤더다.
type PacketHeader struct {
	From     string `json:"from"`
	CreateAt string `json:"createAt"`
	TraceID  string `json:"traceId"`
}

// Packet 은 표준 메시지 봉투다. JSON 본문은 header + data 로 구성된다.
// consumer 쪽에서는 ctx.Bind(&Packet[MyDTO]{}) 로 역직렬화한다.
type Packet[T any] struct {
	Header PacketHeader `json:"header"`
	Data   T            `json:"data"`
}

// NewPacket 은 from/data 로 새 Packet 을 만든다. TraceID 는 자동 생성된다.
func NewPacket[T any](from string, data T) Packet[T] {
	return Packet[T]{
		Header: PacketHeader{
			From:     from,
			CreateAt: time.Now().Format(TimeFormat),
			TraceID:  uuid.NewString(),
		},
		Data: data,
	}
}

// CreateAt 은 헤더의 생성 시각을 time.Time 으로 파싱해 돌려준다.
func (p Packet[T]) CreateAt() time.Time {
	t, _ := time.ParseInLocation(TimeFormat, p.Header.CreateAt, time.Local)
	return t
}
