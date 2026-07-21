package consumer

import (
	"context"
	"hash/fnv"

	"github.com/IBM/sarama"
)

// job 은 워커가 처리할 작업 단위다.
type job struct {
	msg     *sarama.ConsumerMessage
	session sarama.ConsumerGroupSession
	// done 은 처리가 끝났음을 알리는 콜백이다(claim 단위 대기 종료용).
	done func()
}

// workerPool 은 고정 개수의 워커 goroutine 으로 메시지를 병렬 처리한다.
//
// 라우팅 정책: 각 메시지는 (topic, partition) 해시로 특정 워커에 고정 배정된다.
// 동일한 topic-partition 은 항상 같은 워커의 단일 FIFO 큐로 흐르므로,
// 파티션 단위 처리 순서와 오프셋 마킹의 단조 증가가 보장된다.
type workerPool struct {
	queues   []chan job
	handlers map[Topic]MessageHandler
	n        int
	done     chan struct{} // 모든 워커 종료를 알리는 신호
}

// newWorkerPool 은 n 개의 워커를 기동한다. queueSize 는 워커별 큐 버퍼 크기다.
func newWorkerPool(n, queueSize int, handlers map[Topic]MessageHandler) *workerPool {
	wp := &workerPool{
		queues:   make([]chan job, n),
		handlers: handlers,
		n:        n,
		done:     make(chan struct{}),
	}

	remaining := n
	finished := make(chan struct{})
	for i := 0; i < n; i++ {
		ch := make(chan job, queueSize)
		wp.queues[i] = ch
		go func(c chan job) {
			for j := range c {
				wp.process(j)
			}
			finished <- struct{}{}
		}(ch)
	}

	// 모든 워커 goroutine 이 끝나면 done 을 닫는다.
	go func() {
		for range finished {
			remaining--
			if remaining == 0 {
				close(wp.done)
				return
			}
		}
	}()

	return wp
}

// process 는 작업 하나를 처리한다. 핸들러가 커밋을 요청하면 오프셋을 마킹한다.
func (wp *workerPool) process(j job) {
	defer j.done()

	handler, ok := wp.handlers[j.msg.Topic]
	if !ok {
		return
	}

	if handler(NewContext(j.msg)).IsCommit() {
		j.session.MarkMessage(j.msg, "")
	}
}

// submit 은 메시지를 담당 워커 큐에 넣는다. ctx 취소 시 false 를 돌려준다.
func (wp *workerPool) submit(ctx context.Context, j job) bool {
	idx := wp.route(j.msg.Topic, j.msg.Partition)
	select {
	case wp.queues[idx] <- j:
		return true
	case <-ctx.Done():
		return false
	}
}

// route 는 (topic, partition) 을 워커 인덱스로 사상한다.
func (wp *workerPool) route(topic string, partition int32) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(topic))
	_, _ = h.Write([]byte{byte(partition), byte(partition >> 8), byte(partition >> 16), byte(partition >> 24)})
	return int(h.Sum32() % uint32(wp.n))
}

// close 는 모든 워커 큐를 닫고 워커 goroutine 이 모두 종료될 때까지 대기한다.
func (wp *workerPool) close() {
	for _, ch := range wp.queues {
		close(ch)
	}
	<-wp.done
}
