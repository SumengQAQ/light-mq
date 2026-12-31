package api

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// Protect 为 HTTP 入口加上可选的 Bearer Token 校验和请求体大小上限。
// token 为空时不启用鉴权，方便本地开发和测试；生产内网部署建议配置。
func Protect(next http.Handler, token string, maxBodyBytes int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token != "" {
			auth := r.Header.Get("Authorization")
			const prefix = "Bearer "
			if !strings.HasPrefix(auth, prefix) ||
				subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(auth, prefix)), []byte(token)) != 1 {
				WriteError(w, http.StatusUnauthorized, ErrCodeUnauthorized, "unauthorized")
				return
			}
		}
		if r.Body != nil && maxBodyBytes > 0 {
			r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		}
		next.ServeHTTP(w, r)
	})
}
