//go:build !windows

package netx

import (
	"net/http"
	"net/url"
	"time"
)

// SystemProxyFunc 在非 Windows 平台优先跳过回环地址并遵循环境变量代理设置。
func SystemProxyFunc() func(*http.Request) (*url.URL, error) {
	return func(req *http.Request) (*url.URL, error) {
		if req == nil || req.URL == nil {
			return nil, nil
		}
		if isLoopbackHost(req.URL.Hostname()) {
			return nil, nil
		}
		return http.ProxyFromEnvironment(req)
	}
}

// HasActiveSystemProxy 返回当前是否检测到环境变量代理处于启用状态。
func HasActiveSystemProxy() bool {
	probeReq, err := http.NewRequest(http.MethodGet, "https://github.com/", nil)
	if err != nil {
		return false
	}
	u, err := SystemProxyFunc()(probeReq)
	return err == nil && u != nil
}

// NewSystemProxyClient 创建自动遵循环境变量代理的 HTTP 客户端。
func NewSystemProxyClient(totalTimeout time.Duration) *http.Client {
	tr := &http.Transport{
		Proxy:                 SystemProxyFunc(),
		DialContext:           (&syscallDialer{}).dialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: 25 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &http.Client{
		Transport: tr,
		Timeout:   totalTimeout,
	}
}
