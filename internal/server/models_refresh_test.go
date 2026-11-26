package server

import (
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"wild-work/internal/auth"
	"wild-work/internal/pool"
	"wild-work/internal/provider"
)

// modelsUpstream 可按账号设定模型接口结果的假上游（其余方法复用 rotateUpstream）。
type modelsUpstream struct {
	rotateUpstream
	mu   sync.Mutex
	fail map[string]error // uid → FetchModels 错误（缺省成功）
	list []provider.ModelInfo

	calls []string // FetchModels 调用的 uid 序列
}

func (u *modelsUpstream) FetchModels(a *auth.Auth) ([]provider.ModelInfo, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.calls = append(u.calls, a.UID)
	if err := u.fail[a.UID]; err != nil {
		return nil, err
	}
	return u.list, nil
}

func (u *modelsUpstream) callList() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string{}, u.calls...)
}

func (u *modelsUpstream) callCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.calls)
}

func errStatus(status int) error {
	return &provider.Error{Kind: provider.ErrClient, Status: status, Msg: "<html>"}
}

// newModelsRuntime 建一个单渠道 Handler+Runtime；uids 按顺序积分递减（靠前者先被抽中）。
func newModelsRuntime(kind provider.Kind, u *modelsUpstream, uids ...string) (*Handler, *Runtime) {
	p := pool.New("")
	for i, uid := range uids {
		p.Add(&auth.Auth{UID: uid})
		p.SetCredits(uid, int64(1000*(len(uids)-i)))
	}
	rt := &Runtime{Kind: kind, Pool: p, Upstream: u}
	h := &Handler{cfg: Config{Runtimes: map[provider.Kind]*Runtime{kind: rt}}}
	return h, rt
}

func resetDynamicModelsCache() {
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()
}

// expireCache 让缓存过期（TTL 1h 等不起，直接把刷新时刻拨回 2 小时前）。
func expireCache(rt *Runtime) {
	old := time.Now().Add(-2 * time.Hour)
	rt.mu.Lock()
	rt.fetched = old
	rt.mu.Unlock()
	if rt.Kind == provider.WorkBuddy {
		dynamicModelsCache.Lock()
		dynamicModelsCache.fetched = old
		dynamicModelsCache.Unlock()
	}
}

func waitFailCooldown(t *testing.T, rt *Runtime) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !modelsInFailCooldown(rt) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !modelsInFailCooldown(rt) {
		t.Fatal("后台刷新未在预期内结束（未进入失败冷却）")
	}
}

var refreshTestKinds = []provider.Kind{provider.WorkBuddy, provider.TraeWork}

// 回归（2026-11-26 事故）：TTL 到期重拉失败时必须回落上一次成功的表。
// 旧行为返回 nil → 目录为空 → 全模型「does not exist」2h15m。
func TestModelsRefreshFailureServesStale(t *testing.T) {
	for _, kind := range refreshTestKinds {
		resetDynamicModelsCache()
		list := []provider.ModelInfo{{ID: "deepseek-v4.1-flash"}, {ID: "glm-5.3"}}
		u := &modelsUpstream{fail: map[string]error{}, list: list}
		h, rt := newModelsRuntime(kind, u, "u1")

		if got := h.fetchRuntimeModels(rt); len(got) != 2 {
			t.Fatalf("[%s] 冷启动应拉到 2 个模型, got %d", kind, len(got))
		}
		u.mu.Lock()
		u.fail["u1"] = errStatus(http.StatusUnauthorized)
		u.mu.Unlock()
		expireCache(rt)

		if got := h.fetchRuntimeModels(rt); len(got) != 2 || got[0].ID != "deepseek-v4.1-flash" {
			t.Fatalf("[%s] 刷新失败必须回落旧表, got %v", kind, got)
		}
		waitFailCooldown(t, rt) // 后台刷新已跑完并失败
		// 失败冷却期内、再次过期后调用，仍是旧表而非 nil
		if got := h.fetchRuntimeModels(rt); len(got) != 2 {
			t.Fatalf("[%s] 失败冷却期内也应回落旧表, got %v", kind, got)
		}
		if st, ok := rt.Pool.Status("u1"); !ok || !st.Cooling {
			t.Fatalf("[%s] 模型接口回 401 的账号应被冷却", kind)
		}
	}
}

// 冷启动：被封的高积分号回 401 时换号重试，不死磕同一个号。
func TestModelsRefreshRotatesPastBannedAccounts(t *testing.T) {
	for _, kind := range refreshTestKinds {
		resetDynamicModelsCache()
		list := []provider.ModelInfo{{ID: "alive-model"}}
		u := &modelsUpstream{fail: map[string]error{
			"dead1": errStatus(http.StatusUnauthorized),
			"dead2": errStatus(http.StatusUnauthorized),
			"dead3": errStatus(http.StatusUnauthorized),
		}, list: list}
		h, rt := newModelsRuntime(kind, u, "dead1", "dead2", "dead3", "alive")

		got := h.fetchRuntimeModels(rt)
		if len(got) != 1 || got[0].ID != "alive-model" {
			t.Fatalf("[%s] 应越过被封号拉到表, got %v", kind, got)
		}
		// 换号在第一次成功处停止：被实际试到的死号都已冷却（下次不再被抽中），
		// 健康号未被误伤；top-3 随机，最多第 4 个账号必然是 alive。
		calls := u.callList()
		if len(calls) > 4 {
			t.Fatalf("[%s] 最多换到第 4 个账号, 实际调用 %d 次: %v", kind, len(calls), calls)
		}
		for _, uid := range calls {
			st, ok := rt.Pool.Status(uid)
			if !ok {
				t.Fatalf("[%s] %s 不在池中", kind, uid)
			}
			if uid == "alive" && st.Cooling {
				t.Fatalf("[%s] 健康号不应被冷却", kind)
			}
			if uid != "alive" && !st.Cooling {
				t.Fatalf("[%s] %s 回 401 后应被冷却", kind, uid)
			}
		}
	}
}

// 全部失败且无旧表：返回 nil（静态兜底）并进入失败冷却，不无限重试。
func TestModelsRefreshAllFailCoolsDown(t *testing.T) {
	for _, kind := range refreshTestKinds {
		resetDynamicModelsCache()
		u := &modelsUpstream{fail: map[string]error{
			"a": errStatus(http.StatusUnauthorized),
			"b": errStatus(http.StatusUnauthorized),
		}}
		h, rt := newModelsRuntime(kind, u, "a", "b")
		if got := h.fetchRuntimeModels(rt); got != nil {
			t.Fatalf("[%s] 全败且无旧表应返回 nil, got %v", kind, got)
		}
		if !modelsInFailCooldown(rt) {
			t.Fatalf("[%s] 全败后应进入失败冷却", kind)
		}
		h.fetchRuntimeModels(rt) // 冷却期内不再打上游
		if n := u.callCount(); n != 2 {
			t.Fatalf("[%s] 冷却期内不应重试, 上游调用 %d 次", kind, n)
		}
	}
}

// 非鉴权类失败（网络/上游故障）换号无益：只试一次。
func TestModelsRefreshNoRotationOnTransportError(t *testing.T) {
	for _, kind := range refreshTestKinds {
		resetDynamicModelsCache()
		u := &modelsUpstream{fail: map[string]error{
			"a": errors.New("dial tcp: connection refused"),
			"b": errors.New("dial tcp: connection refused"),
		}}
		h, rt := newModelsRuntime(kind, u, "a", "b")
		h.fetchRuntimeModels(rt)
		if n := u.callCount(); n != 1 {
			t.Fatalf("[%s] 网络类失败不应换号, 上游调用 %d 次", kind, n)
		}
	}
}

// 面板手动刷新失败不清空旧表（旧行为先清空再重拉）。
func TestRefreshModelsKeepsStaleOnFailure(t *testing.T) {
	for _, kind := range refreshTestKinds {
		resetDynamicModelsCache()
		list := []provider.ModelInfo{{ID: "m1"}, {ID: "m2"}, {ID: "m3"}}
		u := &modelsUpstream{fail: map[string]error{}, list: list}
		h, rt := newModelsRuntime(kind, u, "u1")
		h.fetchRuntimeModels(rt)
		u.mu.Lock()
		u.fail["u1"] = errStatus(http.StatusUnauthorized)
		u.mu.Unlock()

		h.RefreshModels()
		if got := h.fetchRuntimeModels(rt); len(got) != 3 {
			t.Fatalf("[%s] 手动刷新失败后仍应返回旧表, got %v", kind, got)
		}
	}
}
