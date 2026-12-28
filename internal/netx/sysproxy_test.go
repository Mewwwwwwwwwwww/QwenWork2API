package netx

import (
	"net/http"
	"testing"
)

func TestParseWindowsProxyServerAndBypass(t *testing.T) {
	if u := parseWindowsProxyServer("127.0.0.1:10808", "https"); u == nil || u.String() != "http://127.0.0.1:10808" {
		t.Fatalf("plain host:port failed: %v", u)
	}
	if u := parseWindowsProxyServer("http=127.0.0.1:7890;https=127.0.0.1:7891;socks=127.0.0.1:7892", "https"); u == nil || u.String() != "http://127.0.0.1:7891" {
		t.Fatalf("per-scheme https failed: %v", u)
	}
	if u := parseWindowsProxyServer("socks=127.0.0.1:10808", "https"); u == nil || u.String() != "socks5://127.0.0.1:10808" {
		t.Fatalf("socks scheme fallback failed: %v", u)
	}
	if !matchesWindowsBypass("127.0.0.1", "") || !matchesWindowsBypass("localhost", "") {
		t.Fatalf("loopback must always bypass proxy")
	}
	if !matchesWindowsBypass("10.0.0.5", "localhost;10.*;*.local;<local>") {
		t.Fatalf("wildcard prefix bypass failed")
	}
	if !matchesWindowsBypass("api.local", "localhost;*.local") {
		t.Fatalf("wildcard suffix bypass failed")
	}
	if matchesWindowsBypass("github.com", "localhost;127.*;*.local;<local>") {
		t.Fatalf("github.com must not match bypass list")
	}

	reqLocal, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:19090/version", nil)
	if u, err := SystemProxyFunc()(reqLocal); err != nil || u != nil {
		t.Fatalf("loopback request must never use system proxy, got u=%v err=%v", u, err)
	}
}
