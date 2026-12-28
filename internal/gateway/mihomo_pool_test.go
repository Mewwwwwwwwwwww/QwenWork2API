package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qwenwork2api/internal/accounts"
	"qwenwork2api/internal/config"
	"qwenwork2api/internal/mihomo"
	"qwenwork2api/internal/protocol"
	"qwenwork2api/internal/proxypool"
)

func newMihomoTestServer(t *testing.T) (*Server, *mihomo.Manager, *proxypool.Manager, *accounts.Pool) {
	t.Helper()
	dir := t.TempDir()
	cfgMgr, _, err := config.LoadOrCreate(filepath.Join(dir, "config.json"))
	if err != nil {
		t.Fatalf("LoadOrCreate: %v", err)
	}
	_, _ = cfgMgr.Update(func(c *config.Config) error {
		c.AuthDir = filepath.Join(dir, "auths")
		c.DataDir = filepath.Join(dir, "data")
		return nil
	})
	px := proxypool.NewManager(filepath.Join(dir, "data"), nil)
	pool := accounts.NewPool(cfgMgr, px, nil)
	mh, err := mihomo.NewManager(dir, filepath.Join(dir, "data"), nil)
	if err != nil {
		t.Fatalf("mihomo.NewManager: %v", err)
	}
	srv := NewServer(cfgMgr, pool, px, nil)
	srv.SetMihomoManager(mh)
	return srv, mh, px, pool
}

func TestMihomoNodesToPoolAutoBindAndDeleteCleanup(t *testing.T) {
	srv, mh, px, pool := newMihomoTestServer(t)
	mh.SetNodesForTest(true, []mihomo.SubNode{
		{Name: "🇯🇵 日本 01 · 专线", Port: 20001, DelayMS: 83},
		{Name: "US East 02", Port: 20002, DelayMS: 150},
	})

	callToPool := func(names []string) (int, map[string]any) {
		body, _ := json.Marshal(map[string]any{"names": names})
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/admin/mihomo/nodes/to-pool", bytes.NewReader(body))
		srv.handleAdminMihomoNodesToPool(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}

	code, out := callToPool([]string{"🇯🇵 日本 01 · 专线", "US East 02"})
	if code != http.StatusOK {
		t.Fatalf("nodes/to-pool failed: code=%d out=%v", code, out)
	}
	nodes := px.ListNodes()
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes imported to proxypool, got %d", len(nodes))
	}

	// 重复导入应跳过不重复新增
	code, out = callToPool([]string{"🇯🇵 日本 01 · 专线", "US East 02"})
	if code != http.StatusOK || !strings.Contains(out["message"].(string), "已在池中") {
		t.Fatalf("duplicate to-pool mismatch: code=%d out=%v", code, out)
	}
	if len(px.ListNodes()) != 2 {
		t.Fatalf("duplicate to-pool must not add extra nodes, got %d", len(px.ListNodes()))
	}

	// 添加两个账号并触发「一键一号一 IP 自动分配」
	acc1, _ := pool.SaveNewCredential(&accounts.Credential{SiteID: protocol.SiteCN, UID: "u_ip_1", Name: "IP1", AccessToken: "t1", ExpiresAt: time.Now().Add(time.Hour), Enabled: true})
	acc2, _ := pool.SaveNewCredential(&accounts.Credential{SiteID: protocol.SiteCN, UID: "u_ip_2", Name: "IP2", AccessToken: "t2", ExpiresAt: time.Now().Add(time.Hour), Enabled: true})

	recBind := httptest.NewRecorder()
	reqBind := httptest.NewRequest(http.MethodPost, "/api/admin/proxies/auto-bind", nil)
	srv.handleAdminAutoBindProxies(recBind, reqBind)
	if recBind.Code != http.StatusOK {
		t.Fatalf("auto-bind failed: code=%d body=%s", recBind.Code, recBind.Body.String())
	}
	b1 := px.GetAccountBinding(acc1.ID)
	b2 := px.GetAccountBinding(acc2.ID)
	if b1.Mode != proxypool.BindFixed || b2.Mode != proxypool.BindFixed || b1.ProxyID == "" || b1.ProxyID == b2.ProxyID {
		t.Fatalf("expected distinct fixed proxies (1-account-1-IP), got b1=%+v b2=%+v", b1, b2)
	}

	// 删除订阅节点时应联动清理代理池节点并解绑账号固定出口
	delBody, _ := json.Marshal(map[string]any{"names": []string{"🇯🇵 日本 01 · 专线", "US East 02"}})
	recDel := httptest.NewRecorder()
	reqDel := httptest.NewRequest(http.MethodPost, "/api/admin/mihomo/nodes/delete", bytes.NewReader(delBody))
	srv.handleAdminMihomoDeleteNodes(recDel, reqDel)
	if recDel.Code != http.StatusOK {
		t.Fatalf("mihomo delete failed: code=%d body=%s", recDel.Code, recDel.Body.String())
	}
	if !strings.Contains(recDel.Body.String(), "已同步清理 2 个关联的代理池节点") {
		t.Fatalf("expected cleanup message, got %s", recDel.Body.String())
	}
	if len(px.ListNodes()) != 0 {
		t.Fatalf("expected 0 remaining pool nodes after cascade delete, got %d", len(px.ListNodes()))
	}
	if px.GetAccountBinding(acc1.ID).Mode != proxypool.BindInherit || px.GetAccountBinding(acc2.ID).Mode != proxypool.BindInherit {
		t.Fatalf("expected bindings unbound after cascade delete")
	}
}

func TestPKCELoginAutoBindsSelectedProxy(t *testing.T) {
	srv, _, px, pool := newMihomoTestServer(t)
	node, err := px.AddNode("LoginProxy-JP", "http://127.0.0.1:20099")
	if err != nil {
		t.Fatalf("AddNode: %v", err)
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/adapter/user/account-context":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"user": map[string]any{"id": "uid_pkce_bound", "name": "BoundUser"},
			})
		case "/api/v1/adapter/user/wallets":
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()
	pool.SetTestOverrides(map[protocol.SiteID]string{protocol.SiteIntl: ts.URL}, func(string, protocol.SiteID, time.Duration) *http.Client {
		return ts.Client()
	})

	job := &deviceLoginJob{
		Session: &protocol.DeviceAuthSession{
			SessionID: "sess-pkce-bind",
			SiteID:    protocol.SiteIntl,
			ProxyID:   node.ID,
			ProxyName: node.Name,
		},
		Status: "pending",
	}
	res := &protocol.AuthTokenResult{
		SiteID:        protocol.SiteIntl,
		GatewayOrigin: ts.URL,
		AccessToken:   "at_pkce_bound",
		RefreshToken:  "rt_pkce_bound",
		UserID:        "uid_pkce_bound",
		Name:          "BoundUser",
		ExpiresAt:     time.Now().Add(time.Hour),
		LoginMethod:   "device",
	}
	srv.completeAuthResultLogin(context.Background(), job, ts.Client(), res)

	if job.Status != "success" || job.AccountID == "" {
		t.Fatalf("expected PKCE login success, got status=%s err=%s", job.Status, job.Error)
	}
	b := px.GetAccountBinding(job.AccountID)
	if b.Mode != proxypool.BindFixed || b.ProxyID != node.ID {
		t.Fatalf("PKCE login must immediately bind fixed proxy %s, got %+v", node.ID, b)
	}
}
