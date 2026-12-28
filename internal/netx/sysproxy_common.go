package netx

import (
	"context"
	"net"
	"net/url"
	"strings"
	"time"
)

type syscallDialer struct{}

func (d *syscallDialer) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	nd := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return nd.DialContext(ctx, network, addr)
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" || h == "127.0.0.1" || h == "::1" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

// parseWindowsProxyServer 解析 Windows WinINet ProxyServer 字符串，支持：
// - "127.0.0.1:10808"
// - "http://127.0.0.1:7890" / "socks5://127.0.0.1:10808"
// - "http=127.0.0.1:7890;https=127.0.0.1:7890;socks=127.0.0.1:7891"
func parseWindowsProxyServer(raw, reqScheme string) *url.URL {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	if !strings.Contains(s, "=") {
		return toProxyURL(s, "http")
	}

	byScheme := make(map[string]string)
	for _, part := range strings.Split(s, ";") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(kv[0]))
		v := strings.TrimSpace(kv[1])
		if k != "" && v != "" {
			byScheme[k] = v
		}
	}
	want := strings.ToLower(strings.TrimSpace(reqScheme))
	if v, ok := byScheme[want]; ok {
		return toProxyURL(v, "http")
	}
	if v, ok := byScheme["https"]; ok && want == "https" {
		return toProxyURL(v, "http")
	}
	if v, ok := byScheme["http"]; ok {
		return toProxyURL(v, "http")
	}
	if v, ok := byScheme["socks"]; ok {
		return toProxyURL(v, "socks5")
	}
	return nil
}

func toProxyURL(addr, defaultScheme string) *url.URL {
	s := strings.TrimSpace(addr)
	if s == "" {
		return nil
	}
	if !strings.Contains(s, "://") {
		s = defaultScheme + "://" + s
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return nil
	}
	return u
}

func matchesWindowsBypass(host, override string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "" {
		return false
	}
	if isLoopbackHost(h) {
		return true
	}
	if strings.TrimSpace(override) == "" {
		return false
	}
	for _, rawRule := range strings.Split(override, ";") {
		rule := strings.ToLower(strings.TrimSpace(rawRule))
		if rule == "" {
			continue
		}
		if rule == "<local>" {
			if !strings.Contains(h, ".") {
				return true
			}
			continue
		}
		if rule == h {
			return true
		}
		if strings.HasPrefix(rule, "*.") {
			if strings.HasSuffix(h, rule[1:]) || h == rule[2:] {
				return true
			}
		} else if strings.HasSuffix(rule, ".*") {
			if strings.HasPrefix(h, strings.TrimSuffix(rule, "*")) {
				return true
			}
		} else if strings.HasSuffix(rule, "*") {
			if strings.HasPrefix(h, strings.TrimSuffix(rule, "*")) {
				return true
			}
		}
	}
	return false
}
