// Command producer 는 consumer 예시를 시험하기 위해 각 토픽에 테스트 메시지를 발행한다.
//
//	APP_PHASE=local go run ./cmd/producer -n 10
//
// -n 플래그로 토픽당 발행할 메시지 개수를 지정한다(기본 5).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"time"

	"github.com/heebin2/consumer/internal/app/handler"
	"github.com/heebin2/consumer/internal/config"
	kafka_message "github.com/heebin2/consumer/pkg/kafka/message"
	"github.com/heebin2/consumer/pkg/kafka/producer"
	"github.com/heebin2/consumer/pkg/log"
	"github.com/heebin2/consumer/pkg/phase"
	"github.com/pkg/errors"
)

func main() {
	count := flag.Int("n", 5, "number of messages to publish per topic")
	flag.Parse()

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

	p, err := producer.NewProducer(cfg.Producer)
	if err != nil {
		log.Panicf("%+v", errors.Wrap(err, "new producer failed"))
	}
	if err := p.Open(); err != nil {
		log.Panicf("%+v", errors.Wrap(err, "producer open failed"))
	}
	defer p.Close()

	for i := 0; i < *count; i++ {
		msgs := []kafka_message.Message{
			buildMessage(cfg.Topics.Order, "producer-example", kafka_message.NewPacket("producer-example", handler.OrderData{
				OrderID:  fmt.Sprintf("order-%d", i),
				UserID:   fmt.Sprintf("user-%d", i%3),
				Amount:   int64(1000 * (i + 1)),
				Currency: "KRW",
			})),
			buildMessage(cfg.Topics.Payment, "producer-example", kafka_message.NewPacket("producer-example", handler.PaymentData{
				PaymentID: fmt.Sprintf("pay-%d", i),
				OrderID:   fmt.Sprintf("order-%d", i),
				Approved:  i%2 == 0,
			})),
			buildMessage(cfg.Topics.Shipment, "producer-example", kafka_message.NewPacket("producer-example", handler.ShipmentData{
				ShipmentID: fmt.Sprintf("ship-%d", i),
				OrderID:    fmt.Sprintf("order-%d", i),
				Carrier:    "CJ",
			})),
		}
		if err := p.Send(msgs...); err != nil {
			log.Panicf("%+v", errors.Wrap(err, "send failed"))
		}
	}

	log.Infof("published %d messages to each of 3 topics", *count)
}

// buildMessage 는 key/packet 으로부터 발행용 Message 를 만든다.
func buildMessage[T any](topic, key string, packet kafka_message.Packet[T]) kafka_message.Message {
	value, _ := json.Marshal(packet)
	return kafka_message.Message{
		Topic: topic,
		Key:   key,
		Value: string(value),
	}
}
