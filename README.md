# consumer

[![test](https://github.com/heebin2/consumer/actions/workflows/test.yml/badge.svg)](https://github.com/heebin2/consumer/actions/workflows/test.yml)

여러 Kafka 토픽을 **원하는 워커(goroutine) 수만큼** 병렬로 소비하는 Go 라이브러리이자, 그 사용 예시 프로그램이다.

- **`pkg/`** — 다른 프로젝트에서 import 해서 쓰는 재사용 라이브러리
- **`internal/`** — 위 `pkg` 를 사용하는 예시 애플리케이션
- **`cmd/`** — 실행 진입점 (consumer / producer)

`bitbucket.org/laundrygo/lg-go-lib` 의 Kafka 패턴을 참고하되, 기존 라이브러리에 없던 **설정 가능한 워커 풀**을 추가한 것이 핵심이다. (IBM/sarama 기반)

## 왜 워커 풀인가

sarama 컨슈머 그룹은 파티션마다 goroutine 을 띄우므로 **병렬성 = 파티션 수**로 고정된다. 이 라이브러리는 그 위에 `Config.Workers` 개의 워커 풀을 얹어 처리 동시성을 명시적으로 제어한다.

메시지는 `(topic, partition)` 해시로 특정 워커에 **고정 라우팅**된다. 따라서:

- 동일 파티션 메시지는 항상 같은 워커의 단일 FIFO 큐로 흐른다 → **파티션 단위 순서 보장**
- 오프셋 마킹(`MarkMessage`)이 파티션별로 단조 증가 → **커밋 정확성 보장**
- `ConsumeClaim` 은 자신이 넘긴 작업이 모두 끝날 때까지 대기 후 반환 → 리밸런스/종료 시에도 세션이 유효한 동안에만 커밋

## 디렉터리 구조

```
consumer/
├── cmd/
│   ├── consumer/main.go      # 소비 예제 진입점
│   └── producer/main.go      # 테스트 메시지 발행 진입점
├── config/                   # //go:embed 로 임베드되는 phase 별 설정
│   ├── config.go
│   ├── local.yml
│   └── dev.yml
├── internal/                 # pkg 사용 예시 (앱 내부)
│   ├── config/config.go      # 최상위 설정 조합/로드
│   └── app/
│       ├── app.go            # 컨슈머 구성·핸들러 등록·실행/종료
│       └── handler/          # 토픽별 예시 핸들러 + DTO
├── pkg/                      # import 해서 쓰는 라이브러리
│   ├── kafka/
│   │   ├── consumer/         # 멀티 토픽 + 워커 풀 컨슈머 (핵심)
│   │   ├── producer/         # SyncProducer 래퍼
│   │   └── message/          # Message 값 타입 + Packet[T] 봉투
│   ├── log/                  # slog 래퍼 (Info/Infof/Error/...)
│   ├── phase/                # 실행 환경(local/dev/...) 
│   └── terminate/            # graceful shutdown 시그널 대기
├── docker-compose.yml        # 로컬 단일 노드 Kafka
└── go.mod
```

## 라이브러리 사용법 (`pkg`)

```go
import "github.com/heebin2/consumer/pkg/kafka/consumer"

cfg := consumer.Config{
    Brokers:       []string{"localhost:9092"},
    ConsumerGroup: "my-group",
    OffsetPolicy:  "earliest", // or "latest"
    Workers:       8,          // 원하는 워커(쓰레드) 수. 0 이면 runtime.NumCPU()
}

c, err := consumer.NewConsumer(cfg)
if err != nil { /* ... */ }

// 여러 토픽 등록 (반드시 Open 이전에)
c.Consume("order", func(ctx consumer.Context) consumer.Context {
    var p message.Packet[OrderData]
    if err := ctx.Bind(&p); err != nil {
        return ctx.Commit() // poison message 스킵
    }
    // ... 비즈니스 로직 ...
    return ctx.Commit()     // 성공 → 커밋 / 실패 시 ctx.UnCommit() → 재전송
})
c.Consume("payment", paymentHandler)

c.Open()                       // 백그라운드 소비 시작
defer c.Close()                // 우아한 종료 (in-flight 처리 후 정리)
```

### 핸들러 규약

| 반환 | 의미 |
| --- | --- |
| `ctx.Commit()` | 오프셋 커밋, 소비 완료 |
| `ctx.UnCommit()` | 커밋 안 함 → 메시지 재전송 |
| `ctx.Bind` 에러 처리 | 파싱 실패 시 보통 `Commit()` 으로 스킵 |
| 종료 감지 | `ctx.Error() == consumer.ErrClosedConsumer` |

## 예제 실행 (end-to-end)

```bash
# 1) 로컬 Kafka 기동
docker compose up -d

# 2) 컨슈머 실행 (별도 터미널) — local.yml 의 workers:4 로 3개 토픽 소비
APP_PHASE=local go run ./cmd/consumer

# 3) 테스트 메시지 발행 (또 다른 터미널) — 토픽당 10개
APP_PHASE=local go run ./cmd/producer -n 10
```

컨슈머 터미널에 `order/payment/shipment` 메시지가 파티션·오프셋과 함께 출력된다. `Ctrl+C` 로 우아하게 종료된다.

## 설정 (`config/local.yml`)

```yaml
consumer:
  brokers: ["localhost:9092"]
  consumerGroup: consumer-example-group
  offsetPolicy: earliest
  workers: 4          # 원하는 워커 수
  queueSize: 256      # 워커별 큐 버퍼
topics:
  order: example.order
  payment: example.payment
  shipment: example.shipment
```

phase 는 환경변수 `APP_PHASE`(local|dev)로 선택한다.

## 테스트

```bash
go test ./...
```

Kafka 없이도 워커 풀의 순서 보장·라우팅 결정성·커밋 시맨틱과 설정/컨텍스트 로직을 검증한다.
