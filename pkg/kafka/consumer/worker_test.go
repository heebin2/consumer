package consumer

import (
	"context"
	"sync"
	"testing"

	"github.com/IBM/sarama"
)

// mockSession 은 sarama.ConsumerGroupSession 의 최소 구현이다.
// MarkMessage 로 마킹된 오프셋을 기록한다.
type mockSession struct {
	mu     sync.Mutex
	marked []int64
	ctx    context.Context
}

func newMockSession() *mockSession { return &mockSession{ctx: context.Background()} }

func (m *mockSession) Claims() map[string][]int32               { return nil }
func (m *mockSession) MemberID() string                         { return "test-member" }
func (m *mockSession) GenerationID() int32                      { return 0 }
func (m *mockSession) MarkOffset(string, int32, int64, string)  {}
func (m *mockSession) Commit()                                  {}
func (m *mockSession) ResetOffset(string, int32, int64, string) {}
func (m *mockSession) Context() context.Context                 { return m.ctx }
func (m *mockSession) MarkMessage(msg *sarama.ConsumerMessage, _ string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.marked = append(m.marked, msg.Offset)
}

// TestWorkerPoolRouteDeterministic 은 동일한 (topic, partition) 이
// 항상 같은 워커로 라우팅되는지 검증한다(파티션 순서 보장의 전제).
func TestWorkerPoolRouteDeterministic(t *testing.T) {
	wp := &workerPool{n: 8}
	for i := 0; i < 100; i++ {
		a := wp.route("order", 3)
		b := wp.route("order", 3)
		if a != b {
			t.Fatalf("route not deterministic: %d != %d", a, b)
		}
		if a < 0 || a >= wp.n {
			t.Fatalf("route out of range: %d", a)
		}
	}
	// 서로 다른 파티션은 (해시에 따라) 워커가 갈릴 수 있으나 범위는 유효해야 한다.
	for p := int32(0); p < 32; p++ {
		idx := wp.route("payment", p)
		if idx < 0 || idx >= wp.n {
			t.Fatalf("route out of range for partition %d: %d", p, idx)
		}
	}
}

// TestWorkerPoolOrdering 은 같은 파티션의 메시지가 오프셋 순서대로 처리·마킹되는지
// 검증한다. 워커 여러 개여도 partition 은 단일 워커에 고정되므로 순서가 보장된다.
func TestWorkerPoolOrdering(t *testing.T) {
	const n = 4
	const total = 1000

	var (
		mu       sync.Mutex
		observed []int64
	)
	handlers := map[Topic]MessageHandler{
		"order": func(ctx Context) Context {
			mu.Lock()
			observed = append(observed, ctx.Offset())
			mu.Unlock()
			return ctx.Commit()
		},
	}

	wp := newWorkerPool(n, 256, handlers)
	session := newMockSession()

	var claimWg sync.WaitGroup
	for i := int64(0); i < total; i++ {
		msg := &sarama.ConsumerMessage{
			Topic:     "order",
			Partition: 0, // 모두 같은 파티션 → 순서 보장 대상
			Offset:    i,
			Value:     []byte("{}"),
		}
		claimWg.Add(1)
		if !wp.submit(context.Background(), job{msg: msg, session: session, done: claimWg.Done}) {
			claimWg.Done()
			t.Fatal("submit failed unexpectedly")
		}
	}
	claimWg.Wait()
	wp.close()

	if len(observed) != total {
		t.Fatalf("expected %d processed, got %d", total, len(observed))
	}
	for i := int64(0); i < total; i++ {
		if observed[i] != i {
			t.Fatalf("out of order at %d: got offset %d", i, observed[i])
		}
	}
	if len(session.marked) != total {
		t.Fatalf("expected %d marked, got %d", total, len(session.marked))
	}
}

// TestWorkerPoolUnCommit 은 커밋하지 않은 메시지는 마킹되지 않는지 검증한다.
func TestWorkerPoolUnCommit(t *testing.T) {
	handlers := map[Topic]MessageHandler{
		"order": func(ctx Context) Context { return ctx.UnCommit() },
	}
	wp := newWorkerPool(2, 16, handlers)
	session := newMockSession()

	var claimWg sync.WaitGroup
	claimWg.Add(1)
	wp.submit(context.Background(), job{
		msg:     &sarama.ConsumerMessage{Topic: "order", Partition: 0, Offset: 1, Value: []byte("{}")},
		session: session,
		done:    claimWg.Done,
	})
	claimWg.Wait()
	wp.close()

	if len(session.marked) != 0 {
		t.Fatalf("uncommitted message should not be marked, got %d marks", len(session.marked))
	}
}
