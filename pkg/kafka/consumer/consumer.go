// Package consumer 는 여러 토픽을 원하는 워커(goroutine) 수만큼 병렬로 소비하는
// Kafka consumer 를 제공한다.
//
// 사용 흐름:
//
//	c, _ := consumer.NewConsumer(cfg)
//	c.Consume("order", orderHandler)     // Open 전에 토픽별 핸들러 등록
//	c.Consume("payment", paymentHandler)
//	c.Open()                             // 백그라운드 소비 시작
//	// ... 종료 시점 ...
//	c.Close()                            // 우아한 종료
//
// 동시성 모델:
//   - sarama 컨슈머 그룹은 파티션마다 ConsumeClaim goroutine 을 띄운다.
//   - ConsumeClaim 은 메시지를 직접 처리하지 않고 workerPool 에 위임한다.
//   - workerPool 은 Config.Workers 개의 워커로 병렬 처리하되,
//     (topic, partition) 을 워커에 고정 라우팅하여 파티션 순서를 보장한다.
package consumer

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
	"github.com/heebin2/consumer/pkg/log"
	"github.com/pkg/errors"
)

// Topic 은 토픽 이름 타입 별칭이다.
type Topic = string

// ReconnectTime 은 소비 실패 후 재연결까지 대기 시간이다.
const ReconnectTime = 3 * time.Second

// Consumer 는 Kafka consumer 인터페이스다.
type Consumer interface {
	// Consume 는 토픽별 핸들러를 등록한다. 반드시 Open() 이전에 호출해야 한다.
	Consume(topic string, handler MessageHandler) error
	// Open 은 백그라운드 소비를 시작한다.
	Open() error
	// Close 는 consumer 를 우아하게 종료한다.
	Close() error
}

var _ sarama.ConsumerGroupHandler = (*consumer)(nil)

type consumer struct {
	cfg      Config
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
	handlers map[Topic]MessageHandler
	pool     *workerPool
	isOpen   atomic.Bool
}

// NewConsumer 는 설정을 검증하고 새 Consumer 를 만든다.
func NewConsumer(cfg Config) (Consumer, error) {
	if err := cfg.Valid(); err != nil {
		return nil, errors.Wrap(err, "invalid consumer config")
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &consumer{
		cfg:      cfg,
		ctx:      ctx,
		cancel:   cancel,
		handlers: make(map[Topic]MessageHandler),
	}, nil
}

// Consume 는 토픽별 핸들러를 등록한다. Open() 이전에만 호출 가능하다.
func (c *consumer) Consume(topic string, handler MessageHandler) error {
	if c.isOpen.Load() {
		return errors.Wrap(ErrAlreadyOpened, "cannot add handler after consumer is opened")
	}

	if _, exists := c.handlers[topic]; exists {
		return errors.Errorf("handler for topic %s already exists", topic)
	}

	c.handlers[topic] = handler
	return nil
}

// Open 은 브로커에 연결하고 백그라운드 소비 루프를 시작한다.
func (c *consumer) Open() error {
	if len(c.handlers) == 0 {
		return errors.New("no topic handler registered; call Consume() before Open()")
	}

	saramaCfg, err := c.cfg.Sarama()
	if err != nil {
		return errors.Wrap(err, "invalid sarama config")
	}

	client, err := sarama.NewClient(c.cfg.Brokers, saramaCfg)
	if err != nil {
		return errors.Wrap(err, "new client failed")
	}

	consumerTopics := make([]string, 0, len(c.handlers))
	for topic := range c.handlers {
		consumerTopics = append(consumerTopics, topic)
	}

	brokerTopics, err := client.Topics()
	if err != nil {
		return errors.Wrap(err, "get topics failed")
	}
	for _, topic := range consumerTopics {
		if slices.Index(brokerTopics, topic) < 0 {
			return errors.Errorf("topic not found [%s]", topic)
		}
	}

	conn, err := sarama.NewConsumerGroupFromClient(c.cfg.ConsumerGroup, client)
	if err != nil {
		return errors.Wrapf(err, "new consumer group failed group=%s, brokers=%v", c.cfg.ConsumerGroup, c.cfg.Brokers)
	}

	c.pool = newWorkerPool(c.cfg.workers(), c.cfg.queueSize(), c.handlers)
	c.isOpen.Store(true)

	log.Infof("kafka consumer opened: group=%s topics=%v workers=%d", c.cfg.ConsumerGroup, consumerTopics, c.cfg.workers())

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer func() {
			if err := conn.Close(); err != nil {
				log.Errorf("%+v", errors.Wrap(err, "consumer group close failed"))
			}
		}()

		for {
			select {
			case <-c.ctx.Done():
				return
			default:
			}

			if err := conn.Consume(c.ctx, consumerTopics, c); err != nil {
				log.Errorf("%+v", errors.Wrap(err, "consume failed"))
				time.Sleep(ReconnectTime)
			}
		}
	}()

	return nil
}

// Close 는 소비 루프를 멈추고 워커를 정리한 뒤, 각 핸들러에 종료 신호를 보낸다.
func (c *consumer) Close() error {
	if c.cancel == nil {
		return nil
	}

	// 1) 소비 루프 취소 → ConsumeClaim 들이 in-flight 작업을 워커에 넘긴 뒤 반환.
	c.cancel()
	c.wg.Wait()

	// 2) 워커 큐를 닫고 모든 워커 goroutine 종료 대기.
	if c.pool != nil {
		c.pool.close()
	}

	// 3) 각 핸들러에 종료 컨텍스트(ErrClosedConsumer)를 전달해 정리 기회 제공.
	for _, handler := range c.handlers {
		handler(&contextImpl{err: ErrClosedConsumer})
	}

	return nil
}

// Setup 은 새 세션 시작 시 호출된다.
func (c *consumer) Setup(sarama.ConsumerGroupSession) error { return nil }

// Cleanup 은 세션 종료 시 호출된다.
func (c *consumer) Cleanup(sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim 은 파티션별로 호출되어 메시지를 워커풀에 넘긴다.
//
// claimWg 로 이 claim 이 넘긴 모든 작업의 처리 완료를 기다린 뒤 반환한다.
// 이렇게 하면 session 이 유효한 동안에만 MarkMessage 가 호출되어,
// 리밸런스/종료 시 오프셋 마킹의 정확성이 보장된다.
func (c *consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	var claimWg sync.WaitGroup
	defer claimWg.Wait()

	for {
		select {
		case <-c.ctx.Done():
			return nil
		case <-session.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			if msg == nil {
				continue
			}

			claimWg.Add(1)
			if !c.pool.submit(c.ctx, job{msg: msg, session: session, done: claimWg.Done}) {
				claimWg.Done()
				return nil
			}
		}
	}
}
