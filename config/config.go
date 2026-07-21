// Package embedconfig 는 phase 별 YAML 설정을 바이너리에 임베드하여 제공한다.
//
// 참고 프로젝트(lg-sample-go/config)와 동일하게 //go:embed 로 컴파일 타임에
// 설정을 포함시키고, 런타임에 외부 파일을 읽지 않는다.
package embedconfig

import _ "embed"

//go:embed local.yml
var local []byte

//go:embed dev.yml
var dev []byte

// Config 는 env 에 해당하는 설정 바이트를 돌려준다.
func Config(env string) []byte {
	switch env {
	case "dev":
		return dev
	default:
		return local
	}
}
