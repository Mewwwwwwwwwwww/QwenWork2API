//go:build windows

package netx

import (
	"net/http"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

var (
	advapi32            = syscall.NewLazyDLL("advapi32.dll")
	procRegOpenKeyExW   = advapi32.NewProc("RegOpenKeyExW")
	procRegQueryValueEx = advapi32.NewProc("RegQueryValueExW")
	procRegCloseKey     = advapi32.NewProc("RegCloseKey")
)

const (
	hkeyCurrentUser = uintptr(0x80000001)
	keyQueryValue   = uintptr(0x0001)
	regSZ           = 1
	regExpandSZ     = 2
	regDWORD        = 4
)

type winProxyCache struct {
	mu       sync.Mutex
	loadedAt time.Time
	enabled  bool
	server   string
	override string
}

var cachedWinProxy winProxyCache

// SystemProxyFunc 返回兼容环境变量与 Windows 系统代理（WinINet 注册表）的 http.Transport Proxy 函数：
// 1. 回环地址（127.0.0.1 / localhost / ::1）永远直连；
// 2. 若设置了 HTTP_PROXY / HTTPS_PROXY 等环境变量则优先尊重环境变量；
// 3. 否则自动读取当前用户的 Windows 系统代理设置（兼容 v2rayN / Clash / Mihomo Party 等系统代理模式）。
func SystemProxyFunc() func(*http.Request) (*url.URL, error) {
	return func(req *http.Request) (*url.URL, error) {
		if req == nil || req.URL == nil {
			return nil, nil
		}
		if isLoopbackHost(req.URL.Hostname()) {
			return nil, nil
		}
		if envURL, err := http.ProxyFromEnvironment(req); err == nil && envURL != nil {
			return envURL, nil
		}
		enabled, server, override := readWindowsSystemProxy()
		if !enabled || strings.TrimSpace(server) == "" {
			return nil, nil
		}
		if matchesWindowsBypass(req.URL.Hostname(), override) {
			return nil, nil
		}
		return parseWindowsProxyServer(server, req.URL.Scheme), nil
	}
}

// HasActiveSystemProxy 返回当前是否检测到环境变量或 Windows 系统代理处于启用状态。
func HasActiveSystemProxy() bool {
	probeReq, err := http.NewRequest(http.MethodGet, "https://github.com/", nil)
	if err != nil {
		return false
	}
	u, err := SystemProxyFunc()(probeReq)
	return err == nil && u != nil
}

// NewSystemProxyClient 创建自动遵循环境变量与系统代理的 HTTP 客户端（适合内核下载、更新检查等通用出站请求）。
// totalTimeout 为 0 时不限制响应体总耗时，仅通过拨号、TLS 与响应头超时防止死源卡死。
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

func readWindowsSystemProxy() (enabled bool, server, override string) {
	cachedWinProxy.mu.Lock()
	defer cachedWinProxy.mu.Unlock()
	if !cachedWinProxy.loadedAt.IsZero() && time.Since(cachedWinProxy.loadedAt) < 3*time.Second {
		return cachedWinProxy.enabled, cachedWinProxy.server, cachedWinProxy.override
	}
	en, srv, ov := queryWindowsInternetSettings()
	cachedWinProxy.enabled = en
	cachedWinProxy.server = srv
	cachedWinProxy.override = ov
	cachedWinProxy.loadedAt = time.Now()
	return en, srv, ov
}

func queryWindowsInternetSettings() (enabled bool, server, override string) {
	subKey, err := syscall.UTF16PtrFromString(`Software\Microsoft\Windows\CurrentVersion\Internet Settings`)
	if err != nil {
		return false, "", ""
	}
	var hKey uintptr
	r1, _, _ := procRegOpenKeyExW.Call(
		hkeyCurrentUser,
		uintptr(unsafe.Pointer(subKey)),
		0,
		keyQueryValue,
		uintptr(unsafe.Pointer(&hKey)),
	)
	if r1 != 0 {
		return false, "", ""
	}
	defer procRegCloseKey.Call(hKey)

	if v, ok := regQueryDWORD(hKey, "ProxyEnable"); ok && v == 1 {
		enabled = true
	}
	if !enabled {
		return false, "", ""
	}
	server, _ = regQueryString(hKey, "ProxyServer")
	override, _ = regQueryString(hKey, "ProxyOverride")
	return enabled, strings.TrimSpace(server), strings.TrimSpace(override)
}

func regQueryDWORD(hKey uintptr, name string) (uint32, bool) {
	valName, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		return 0, false
	}
	var typ uint32
	var data uint32
	size := uint32(unsafe.Sizeof(data))
	r1, _, _ := procRegQueryValueEx.Call(
		hKey,
		uintptr(unsafe.Pointer(valName)),
		0,
		uintptr(unsafe.Pointer(&typ)),
		uintptr(unsafe.Pointer(&data)),
		uintptr(unsafe.Pointer(&size)),
	)
	if r1 != 0 || typ != regDWORD {
		return 0, false
	}
	return data, true
}

func regQueryString(hKey uintptr, name string) (string, bool) {
	valName, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		return "", false
	}
	var typ uint32
	var size uint32
	r1, _, _ := procRegQueryValueEx.Call(
		hKey,
		uintptr(unsafe.Pointer(valName)),
		0,
		uintptr(unsafe.Pointer(&typ)),
		0,
		uintptr(unsafe.Pointer(&size)),
	)
	if r1 != 0 || (typ != regSZ && typ != regExpandSZ) || size == 0 || size > 64*1024 {
		return "", false
	}
	buf := make([]uint16, size/2+1)
	r1, _, _ = procRegQueryValueEx.Call(
		hKey,
		uintptr(unsafe.Pointer(valName)),
		0,
		uintptr(unsafe.Pointer(&typ)),
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(unsafe.Pointer(&size)),
	)
	if r1 != 0 {
		return "", false
	}
	return syscall.UTF16ToString(buf), true
}
