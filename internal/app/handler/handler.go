package handler

import (
	"github.com/heebin2/consumer/pkg/kafka/consumer"
	kafka_message "github.com/heebin2/consumer/pkg/kafka/message"
	"github.com/heebin2/consumer/pkg/log"
)

// Handler 는 예시 토픽별 핸들러를 제공한다.
//
// 각 메서드는 consumer.MessageHandler 시그니처(func(Context) Context)를 만족하며,
// 다음 규약을 따른다:
//   - 성공     → ctx.Commit()   (오프셋 커밋, 소비 완료)
//   - 처리 실패 → ctx.UnCommit() (커밋 안 함, 재전송 유발)
//   - 파싱 실패 → ctx.Commit()   (poison message 스킵)
//   - 종료 신호 → ctx.Error() == ErrClosedConsumer 로 감지
type Handler struct{}

// New 는 새 Handler 를 만든다.
func New() *Handler { return &Handler{} }

// Order 는 order 토픽 메시지를 처리한다.
func (h *Handler) Order(ctx consumer.Context) consumer.Context {
	packet := kafka_message.Packet[OrderData]{}
	if err := ctx.Bind(&packet); err != nil {
		if err == consumer.ErrClosedConsumer {
			log.Info("order handler: consumer closed, cleanup done")
			return ctx
		}
		log.Warnf("order handler: bind failed, skip message: %v", err)
		return ctx.Commit()
	}

	log.Infof("order consumed: partition=%d offset=%d orderId=%s amount=%d %s",
		ctx.Partition(), ctx.Offset(), packet.Data.OrderID, packet.Data.Amount, packet.Data.Currency)

	return ctx.Commit()
}

// Payment 는 payment 토픽 메시지를 처리한다.
func (h *Handler) Payment(ctx consumer.Context) consumer.Context {
	packet := kafka_message.Packet[PaymentData]{}
	if err := ctx.Bind(&packet); err != nil {
		if err == consumer.ErrClosedConsumer {
			log.Info("payment handler: consumer closed, cleanup done")
			return ctx
		}
		log.Warnf("payment handler: bind failed, skip message: %v", err)
		return ctx.Commit()
	}

	log.Infof("payment consumed: partition=%d offset=%d paymentId=%s orderId=%s approved=%t",
		ctx.Partition(), ctx.Offset(), packet.Data.PaymentID, packet.Data.OrderID, packet.Data.Approved)

	return ctx.Commit()
}

// Shipment 는 shipment 토픽 메시지를 처리한다.
func (h *Handler) Shipment(ctx consumer.Context) consumer.Context {
	packet := kafka_message.Packet[ShipmentData]{}
	if err := ctx.Bind(&packet); err != nil {
		if err == consumer.ErrClosedConsumer {
			log.Info("shipment handler: consumer closed, cleanup done")
			return ctx
		}
		log.Warnf("shipment handler: bind failed, skip message: %v", err)
		return ctx.Commit()
	}

	log.Infof("shipment consumed: partition=%d offset=%d shipmentId=%s orderId=%s carrier=%s",
		ctx.Partition(), ctx.Offset(), packet.Data.ShipmentID, packet.Data.OrderID, packet.Data.Carrier)

	return ctx.Commit()
}
