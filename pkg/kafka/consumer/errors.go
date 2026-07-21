package consumer

import "errors"

var (
	// ErrClosedConsumer 는 consumer 종료 시 핸들러에게 전달되는 에러다.
	// 핸들러는 ctx.Error() 로 이를 감지해 정리(cleanup) 로직을 수행할 수 있다.
	ErrClosedConsumer = errors.New("closed consumer")
	// ErrInvalidJsonFormat 는 메시지 본문 JSON 파싱 실패를 뜻한다.
	ErrInvalidJsonFormat = errors.New("invalid json format")
	// ErrAlreadyOpened 는 Open() 이후 Consume() 를 호출했을 때 반환된다.
	ErrAlreadyOpened = errors.New("consumer already opened")
)
