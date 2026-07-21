// Package phase 는 실행 환경(local/dev/stage/live)을 나타낸다.
//
// 참고 프로젝트(lg-go-lib/pkg/phase)와 동일하게 환경변수로부터 phase 를 읽어
// 설정 파일 선택 등에 사용한다.
package phase

import "os"

// EnvironmentKey 는 phase 를 읽어오는 환경변수 이름이다.
const EnvironmentKey = "APP_PHASE"

// Phase 는 실행 환경을 나타내는 열거형이다.
type Phase int

const (
	// None 은 미설정(zero value)을 뜻한다.
	None Phase = iota
	// Local 개발자 로컬 환경.
	Local
	// Dev 개발 서버 환경.
	Dev
	// Stage 스테이징 환경.
	Stage
	// Live 운영 환경.
	Live
)

// String 은 phase 의 문자열 표현을 돌려준다. None 은 빈 문자열.
func (p Phase) String() string {
	switch p {
	case Local:
		return "local"
	case Dev:
		return "dev"
	case Stage:
		return "stage"
	case Live:
		return "live"
	default:
		return ""
	}
}

// ToPhase 는 문자열을 Phase 로 변환한다. String() 의 역함수.
func ToPhase(str string) Phase {
	switch str {
	case "local":
		return Local
	case "dev":
		return Dev
	case "stage":
		return Stage
	case "live":
		return Live
	default:
		return None
	}
}

var phase Phase

func init() {
	phase = ToPhase(os.Getenv(EnvironmentKey))
}

// Get 은 패키지 초기화 시점에 환경변수에서 읽은 phase 를 돌려준다.
func Get() Phase { return phase }

// Set 은 phase 를 강제로 지정한다(주로 테스트용).
func Set(p Phase) { phase = p }
