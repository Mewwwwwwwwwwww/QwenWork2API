package proxypool

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBulkImportMaskingAndAccountBinding(t *testing.T) {
	mgr := NewManager(t.TempDir(), nil)

	// 1. 多行 URI + 密码掩码 + 不支持协议反馈
	raw := "http://alice:secret123@127.0.0.1:7890#节点A\nsocks5://127.0.0.1:1080#节点B\nvmess://unsupported\n"
	res := mgr.BulkImport(raw)
	if res.Added != 2 || res.Failed != 1 {
		t.Fatalf("unexpected bulk import result: %+v", res)
	}
	nodes := mgr.ListNodes()
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(nodes))
	}
	if nodes[0].MaskedURL != "http://alice:***@127.0.0.1:7890" || !nodes[0].HasPassword {
		t.Fatalf("password masking failed: %+v", nodes[0])
	}

	// 2. 默认策略为直连
	if got := mgr.ResolveForAccount("acc-1"); got.Mode != StrategyDirect {
		t.Fatalf("default mode must be direct, got %+v", got)
	}

	// 3. 一号一代理固定绑定与删除节点自动解绑
	if err := mgr.SetAccountBinding("acc-1", BindFixed, nodes[0].ID); err != nil {
		t.Fatalf("SetAccountBinding failed: %v", err)
	}
	if got := mgr.ResolveForAccount("acc-1"); got.ProxyID != nodes[0].ID {
		t.Fatalf("expected fixed node %s, got %+v", nodes[0].ID, got)
	}
	if err := mgr.DeleteNode(nodes[0].ID); err != nil {
		t.Fatalf("DeleteNode failed: %v", err)
	}
	if got := mgr.ResolveForAccount("acc-1"); got.Mode != StrategyDirect {
		t.Fatalf("deleting bound node should fallback to direct, got %+v", got)
	}

	// 4. Base64 + Clash YAML 解析
	yamlDoc := "proxies:\n  - name: ClashSocks\n    type: socks5\n    server: 127.0.0.1\n    port: 1081\n"
	b64 := base64.StdEncoding.EncodeToString([]byte(yamlDoc))
	resB64 := mgr.BulkImport(b64)
	if resB64.Added != 1 {
		t.Fatalf("expected 1 node from base64 clash yaml, got %+v", resB64)
	}
}

func TestHTTPClientDoubleCheckedLockingAndProbeUserAgent(t *testing.T) {
	mgr := NewManager(t.TempDir(), nil)

	// 1. 并发首次获取同一 proxyURL+timeout 应返回完全相同的 *http.Client 实例
	const workers = 16
	clients := make([]*http.Client, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			clients[idx] = mgr.HTTPClientForProxyURL("", 15*time.Second)
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 1; i < workers; i++ {
		if clients[i] != clients[0] {
			t.Fatalf("double-checked locking failed: worker %d got distinct *http.Client", i)
		}
	}

	// 2. probeProxy 不得裸发 Go-http-client/1.1，应携带桌面端 UA
	var gotUA string
	var gotVersion string
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		gotVersion = r.Header.Get("X-QwenWork-Version")
		w.WriteHeader(http.StatusOK)
	}))
	defer proxySrv.Close()

	res := probeProxy(context.Background(), ProxyNode{
		ID:   "px_test",
		Name: "LocalHTTPProxy",
		URL:  proxySrv.URL,
	}, "http://gateway.qwenwork.cn/health", 5*time.Second)
	if !res.Healthy {
		t.Fatalf("expected probeProxy healthy, got %+v", res)
	}
	if gotUA == "" || strings.Contains(gotUA, "Go-http-client") || !strings.HasPrefix(gotUA, "qwenwork/") {
		t.Fatalf("probeProxy sent invalid User-Agent: %q", gotUA)
	}
	if gotVersion == "" {
		t.Fatalf("probeProxy missing X-QwenWork-Version header")
	}
}

func TestRemoveNodesByLocalPortsAndLocalLoopbackPort(t *testing.T) {
	cases := map[string]int{
		"http://127.0.0.1:20001":   20001,
		"http://localhost:20002":   20002,
		"http://[::1]:20003":       20003,
		"socks5://127.0.0.1:1080":  1080,
		"http://10.0.0.1:20001":    0,
		"http://example.com:20001": 0,
		"http://127.0.0.1":         0,
		"":                         0,
	}
	for raw, want := range cases {
		if got := localLoopbackPort(raw); got != want {
			t.Fatalf("localLoopbackPort(%q) = %d, want %d", raw, got, want)
		}
	}

	mgr := NewManager(t.TempDir(), nil)
	mgr.BulkImport(strings.Join([]string{
		"http://127.0.0.1:20001#订阅A",
		"http://127.0.0.1:20002#订阅B",
		"http://10.0.0.9:20001#远程同端口节点",
	}, "\n"))
	var localA string
	for _, n := range mgr.ListNodes() {
		if strings.Contains(n.MaskedURL, "127.0.0.1:20001") {
			localA = n.ID
		}
	}
	if localA == "" {
		t.Fatalf("missing local node 20001")
	}
	if err := mgr.SetAccountBinding("acc_1", BindFixed, localA); err != nil {
		t.Fatalf("SetAccountBinding: %v", err)
	}
	if err := mgr.UpdateSettings(PoolSettings{CNMode: StrategyFixed, CNProxyID: localA, IntlMode: StrategyDirect}); err != nil {
		t.Fatalf("UpdateSettings: %v", err)
	}

	removed, unbound, err := mgr.RemoveNodesByLocalPorts([]int{20001})
	if err != nil {
		t.Fatalf("RemoveNodesByLocalPorts: %v", err)
	}
	if removed != 1 || unbound != 2 {
		t.Fatalf("expected removed=1 unbound=2 (account + CN default), got removed=%d unbound=%d", removed, unbound)
	}
	if len(mgr.ListNodes()) != 2 {
		t.Fatalf("expected 2 remaining nodes (localB + remote same port), got %d", len(mgr.ListNodes()))
	}
	if b := mgr.GetAccountBinding("acc_1"); b.Mode != BindInherit {
		t.Fatalf("account binding should fallback to inherit, got %+v", b)
	}
	if st := mgr.GetSettings(); st.CNMode != StrategyDirect {
		t.Fatalf("CN default mode should fallback to direct, got %+v", st)
	}
}

func TestAutoBindAccountsOneAccountOneIPAndFallback(t *testing.T) {
	mgr := NewManager(t.TempDir(), nil)
	nSlow, _ := mgr.AddNode("Node-Slow", "http://127.0.0.1:20003")
	nFast, _ := mgr.AddNode("Node-Fast", "http://127.0.0.1:20001")
	nMid, _ := mgr.AddNode("Node-Mid", "http://127.0.0.1:20002")
	nDead, _ := mgr.AddNode("Node-Dead", "http://127.0.0.1:20004")

	mgr.SetNodeHealthForTest(nSlow.ID, true, 180)
	mgr.SetNodeHealthForTest(nFast.ID, true, 30)
	mgr.SetNodeHealthForTest(nMid.ID, true, 90)
	mgr.SetNodeHealthForTest(nDead.ID, false, 0)

	// acc1 已有效绑定 nFast；acc2 指向已死节点 nDead；acc3/acc4 未绑定
	_ = mgr.SetAccountBinding("acc1", BindFixed, nFast.ID)
	_ = mgr.SetAccountBinding("acc2", BindFixed, nDead.ID)

	res, err := mgr.AutoBindAccounts([]string{"acc1", "acc2", "acc3", "acc4"})
	if err != nil {
		t.Fatalf("AutoBindAccounts: %v", err)
	}
	if res.SkippedAlready != 1 || res.AssignedCount != 3 || res.SharedFallback != 1 || res.AvailableNodes != 3 {
		t.Fatalf("unexpected AutoBindResult: %+v", res)
	}
	// acc1 保持 nFast；acc2 应优先分到未占用的最低延迟 nMid；acc3 分到未占用的 nSlow；acc4 因 3 个健康节点已满，按最少占用+最低延迟共享 nFast
	if b := mgr.GetAccountBinding("acc1"); b.ProxyID != nFast.ID {
		t.Fatalf("acc1 should keep nFast, got %+v", b)
	}
	if b := mgr.GetAccountBinding("acc2"); b.ProxyID != nMid.ID {
		t.Fatalf("acc2 (rebound from dead) should get unoccupied fastest nMid, got %+v", b)
	}
	if b := mgr.GetAccountBinding("acc3"); b.ProxyID != nSlow.ID {
		t.Fatalf("acc3 should get last unoccupied nSlow, got %+v", b)
	}
	if b := mgr.GetAccountBinding("acc4"); b.ProxyID != nFast.ID {
		t.Fatalf("acc4 (shared fallback) should pick least-used fastest nFast, got %+v", b)
	}
}
