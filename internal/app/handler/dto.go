// Package handler 는 토픽별 메시지 처리 로직을 담는 예시 핸들러 모음이다.
package handler

// OrderData 는 order 토픽 메시지 본문(Packet.Data)이다.
type OrderData struct {
	OrderID  string `json:"orderId"`
	UserID   string `json:"userId"`
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

// PaymentData 는 payment 토픽 메시지 본문이다.
type PaymentData struct {
	PaymentID string `json:"paymentId"`
	OrderID   string `json:"orderId"`
	Approved  bool   `json:"approved"`
}

// ShipmentData 는 shipment 토픽 메시지 본문이다.
type ShipmentData struct {
	ShipmentID string `json:"shipmentId"`
	OrderID    string `json:"orderId"`
	Carrier    string `json:"carrier"`
}
