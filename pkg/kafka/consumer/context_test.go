package consumer

import (
	"testing"

	"github.com/IBM/sarama"
)

type payload struct {
	Name string `json:"name"`
}

func TestContextBindAndCommit(t *testing.T) {
	msg := &sarama.ConsumerMessage{
		Topic:     "order",
		Partition: 2,
		Offset:    42,
		Key:       []byte("k1"),
		Value:     []byte(`{"name":"gm"}`),
	}
	ctx := NewContext(msg)

	var p payload
	if err := ctx.Bind(&p); err != nil {
		t.Fatalf("bind failed: %v", err)
	}
	if p.Name != "gm" {
		t.Fatalf("expected name=gm, got %s", p.Name)
	}
	if ctx.Topic() != "order" || ctx.Partition() != 2 || ctx.Offset() != 42 || ctx.Key() != "k1" {
		t.Fatalf("unexpected metadata: %s/%d/%d/%s", ctx.Topic(), ctx.Partition(), ctx.Offset(), ctx.Key())
	}

	if ctx.IsCommit() {
		t.Fatal("default should not be committed")
	}
	if !ctx.Commit().IsCommit() {
		t.Fatal("Commit() should mark committed")
	}
	if ctx.UnCommit().IsCommit() {
		t.Fatal("UnCommit() should unmark")
	}
}

func TestContextBindInvalidJSON(t *testing.T) {
	ctx := NewContext(&sarama.ConsumerMessage{Value: []byte("not-json")})
	var p payload
	if err := ctx.Bind(&p); err != ErrInvalidJsonFormat {
		t.Fatalf("expected ErrInvalidJsonFormat, got %v", err)
	}
}

func TestContextClosed(t *testing.T) {
	ctx := NewContext(nil)
	if ctx.Error() != ErrClosedConsumer {
		t.Fatalf("nil message should yield ErrClosedConsumer, got %v", ctx.Error())
	}
	var p payload
	if err := ctx.Bind(&p); err != ErrClosedConsumer {
		t.Fatalf("Bind on closed ctx should return ErrClosedConsumer, got %v", err)
	}
}
