package scheduler

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"wild-work/internal/auth"
	"wild-work/internal/pool"
	"wild-work/internal/provider"
	"wild-work/internal/upstream"
)

func TestNextFire(t *testing.T) {
	loc := time.Local
	now := time.Date(2026, 7, 27, 10, 0, 0, 0, loc)
	next := nextFire(now, []int{9, 21})
	if next.Hour() != 21 || next.Day() != 27 {
		t.Errorf("next=%v want 21:00 same day", next)
	}
	now = time.Date(2026, 7, 27, 22, 0, 0, 0, loc)
	next = nextFire(now, []int{9, 21})
	if next.Hour() != 9 || next.Day() != 28 {
		t.Errorf("next=%v want 09:00 next day", next)
	}
	now = time.Date(2026, 7, 27, 9, 0, 0, 0, loc)
	next = nextFire(now, []int{9})
	if next.Day() != 28 {
		t.Errorf("exact match should roll to next day: %v", next)
	}
}

func TestNextFireMergesSchedules(t *testing.T) {
	now := time.Date(2026, 7, 27, 20, 0, 0, 0, time.Local)
	next := nextFire(now, []int{9, 21, 22})
	if next.Hour() != 21 {
		t.Errorf("next=%v want 21 (earliest of 21/22)", next)
	}
}

func TestNextFireMinutes(t *testing.T) {
	now := time.Date(2026, 7, 27, 9, 5, 0, 0, time.Local)
	next := nextFireMinutes(now, []int{9 * 60, 9*60 + 30, 21 * 60})
	if next.Hour() != 9 || next.Minute() != 30 || next.Day() != 27 {
		t.Errorf("next=%v want 09:30 same day", next)
	}
	now = time.Date(2026, 7, 27, 9, 30, 0, 0, time.Local)
	next = nextFireMinutes(now, []int{9*60 + 30})
	if next.Day() != 28 || next.Hour() != 9 || next.Minute() != 30 {
		t.Errorf("exact match should roll to next day: %v", next)
	}
}

// fakeUpstream 同时模拟 billing 与 refresh。
type fakeUpstream struct {
	checkinCalls   atomic.Int32
	refreshCalls   atomic.Int32
	resourceRemain int64
}

func (f *fakeUpstream) FetchModelPricing(a *auth.Auth) ([]provider.ModelPricing, error) {
	return nil, nil
}

func (f *fakeUpstream) UserResourceDetail(a *auth.Auth) (int64, []provider.ResourceItem, error) {
	return 0, nil, nil
}

func (f *fakeUpstream) server() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/daily-checkin"):
			f.checkinCalls.Add(1)
			w.Write([]byte(`{"code":0,"msg":"ok","data":{}}`))
		case strings.HasSuffix(r.URL.Path, "/get-user-resource"):
			w.Write([]byte(`{"code":0,"data":{"Response":{"Data":{"Accounts":[{"CycleCapacitySize":100,"CycleCapacityRemain":` +
				jsonI64(f.resourceRemain) + `,"CycleCapacityUsed":0}]}}}}`))
		case strings.HasSuffix(r.URL.Path, "/token/refresh"):
			f.refreshCalls.Add(1)
			w.Write([]byte(`{"code":0,"data":{"accessToken":"new","expiresIn":3600}}`))
		default:
			http.Error(w, "not found", 404)
		}
	}))
}

func jsonI64(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestRunCheckinReenablesCoolingAccount(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 500}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999}
	p.Add(a)
	p.Cooldown("u1", pool.CoolHard, time.Hour, "余额不足")

	up := &upstream.Client{
		HTTP:            srv.Client(),
		ChatBaseCN:      srv.URL,
		BillingBaseCN:   srv.URL,
		ChatBaseGlobal:  srv.URL,
		BillingBaseGlob: srv.URL,
	}
	s := New(Config{
		Pool:           p,
		Upstream:       up,
		CheckinHours:   []int{9, 21},
		KeepaliveHours: []int{22},
	})
	s.RunCheckinNow()
	if f.checkinCalls.Load() != 1 {
		t.Errorf("checkin calls=%d", f.checkinCalls.Load())
	}
	st, _ := p.Status("u1")
	if st.Cooling {
		t.Errorf("account should be reenabled after checkin with credits: %+v", st)
	}
	if st.Credits != 500 {
		t.Errorf("credits=%d want 500", st.Credits)
	}
}

func TestRunKeepaliveRefreshesTokens(t *testing.T) {
	f := &fakeUpstream{}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1}
	p.Add(a)

	up := &upstream.Client{
		HTTP:            srv.Client(),
		ChatBaseCN:      srv.URL,
		BillingBaseCN:   srv.URL,
		ChatBaseGlobal:  srv.URL,
		BillingBaseGlob: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	s.RunKeepaliveNow()
	if f.refreshCalls.Load() != 1 {
		t.Errorf("refresh calls=%d", f.refreshCalls.Load())
	}
	if a.AccessToken != "new" {
		t.Errorf("token not updated: %s", a.AccessToken)
	}
}

func TestRunKeepaliveSessionDeadDisables(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(401)
		w.Write([]byte(`{"code":12153,"msg":"Offline user session not found"}`))
	}))
	defer srv.Close()

	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1}
	p.Add(a)

	up := &upstream.Client{
		HTTP:            srv.Client(),
		ChatBaseCN:      srv.URL,
		BillingBaseCN:   srv.URL,
		ChatBaseGlobal:  srv.URL,
		BillingBaseGlob: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	// 新语义：单次 12153 不禁用（多为抖动误报），连续 3 次才禁用
	s.RunKeepaliveNow()
	if st, _ := p.Status("u1"); st.Disabled {
		t.Errorf("single 12153 must not disable: %+v", st)
	}
	s.RunKeepaliveNow()
	if st, _ := p.Status("u1"); st.Disabled {
		t.Errorf("second 12153 must not disable: %+v", st)
	}
	s.RunKeepaliveNow()
	if st, _ := p.Status("u1"); !st.Disabled {
		t.Errorf("third consecutive 12153 should disable: %+v", st)
	}
}

func TestCheckinErrorDoesNotCrash(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		w.Write([]byte(`boom`))
	}))
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	up := &upstream.Client{
		HTTP:            srv.Client(),
		ChatBaseCN:      srv.URL,
		BillingBaseCN:   srv.URL,
		ChatBaseGlobal:  srv.URL,
		BillingBaseGlob: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	// 不应 panic
	s.RunCheckinNow()
	s.RunKeepaliveNow()
	_ = errors.New("unused")
}

func TestSetCheckinHoursRoundtrip(t *testing.T) {
	s := New(Config{})
	s.SetCheckinHours([]int{7, 19})
	got := s.CheckinHours()
	if len(got) != 2 || got[0] != 7 || got[1] != 19 {
		t.Errorf("hours=%v want [7 19]", got)
	}
}

func TestSetCheckinMinutesRoundtrip(t *testing.T) {
	s := New(Config{})
	s.SetCheckinMinutes([]int{21*60 + 30, 7*60 + 5})
	got := s.CheckinTimes()
	if len(got) != 2 || got[0] != "07:05" || got[1] != "21:30" {
		t.Errorf("times=%v", got)
	}
}

func TestCheckinRefreshesExpiredToken(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 300}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1, FilePath: filepath.Join(t.TempDir(), "auth.json")}
	p.Add(a)
	up := &upstream.Client{
		HTTP:            srv.Client(),
		ChatBaseCN:      srv.URL,
		BillingBaseCN:   srv.URL,
		ChatBaseGlobal:  srv.URL,
		BillingBaseGlob: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	res, err := s.CheckinAccount("u1")
	if err != nil {
		t.Fatal(err)
	}
	if !res.OK || f.refreshCalls.Load() != 1 || f.checkinCalls.Load() != 1 {
		t.Errorf("res=%+v refresh=%d checkin=%d", res, f.refreshCalls.Load(), f.checkinCalls.Load())
	}
	if got := p.AuthByUID("u1").AccessToken; got != "new" {
		t.Errorf("access token=%q want new", got)
	}
}

func TestIsAlreadyRequiresExplicitMarker(t *testing.T) {
	if isAlready(errors.New("checkin claim failed: operation too frequent")) {
		t.Fatal("rate limit must not be treated as already checked in")
	}
	if !isAlready(errors.New("checkin claim code=9095")) {
		t.Fatal("code 9095 should be treated as already checked in")
	}
}

func TestCheckinObserverReceivesFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream down", http.StatusBadGateway)
	}))
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	up := &upstream.Client{HTTP: srv.Client(), BillingBaseCN: srv.URL, ChatBaseCN: srv.URL, BillingBaseGlob: srv.URL, ChatBaseGlobal: srv.URL}
	s := New(Config{Pool: p, Upstream: up, Name: "traework"})
	var got CheckinResult
	s.SetCheckinObserver(func(r CheckinResult) { got = r })
	res, err := s.CheckinAccount("u1")
	if err != nil {
		t.Fatal(err)
	}
	if res.OK || got.OK || got.Msg == "" {
		t.Fatalf("result=%+v observer=%+v", res, got)
	}
}

func TestCheckinAccountRecordsResult(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 300}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	up := &upstream.Client{
		HTTP:            srv.Client(),
		ChatBaseCN:      srv.URL,
		BillingBaseCN:   srv.URL,
		ChatBaseGlobal:  srv.URL,
		BillingBaseGlob: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	res, err := s.CheckinAccount("u1")
	if err != nil {
		t.Fatal(err)
	}
	if !res.OK || !res.HasRemain || res.Remain != 300 {
		t.Errorf("res=%+v", res)
	}
	st, _ := p.Status("u1")
	if !st.LastCheckinOK || st.LastCheckinAt.IsZero() || st.Credits != 300 {
		t.Errorf("status=%+v", st)
	}
	// 未知账号报错
	if _, err := s.CheckinAccount("nope"); err == nil {
		t.Error("want error for unknown uid")
	}
}

func testUpstreamFor(srv *httptest.Server) *upstream.Client {
	return &upstream.Client{
		HTTP:            srv.Client(),
		ChatBaseCN:      srv.URL,
		BillingBaseCN:   srv.URL,
		ChatBaseGlobal:  srv.URL,
		BillingBaseGlob: srv.URL,
	}
}

// 定时续期只续「快过期的」账号：access token 28 天有效，天天全量续期会让
// 全部账号在同一分钟从同一 IP 集中续期（上游已对其限流 429）。
func TestKeepaliveScheduledOnlyRefreshesExpiring(t *testing.T) {
	f := &fakeUpstream{}
	srv := f.server()
	defer srv.Close()
	oldGap := keepaliveRefreshGap
	keepaliveRefreshGap = func() time.Duration { return 0 }
	defer func() { keepaliveRefreshGap = oldGap }()

	p := pool.New("")
	fresh := &auth.Auth{UID: "fresh", AccessToken: "old", RefreshToken: "rt", ExpiresAt: time.Now().Add(20 * 24 * time.Hour).Unix()}
	expiring := &auth.Auth{UID: "expiring", AccessToken: "old", RefreshToken: "rt", ExpiresAt: time.Now().Add(3 * 24 * time.Hour).Unix()}
	p.Add(fresh)
	p.Add(expiring)

	s := New(Config{Pool: p, Upstream: testUpstreamFor(srv)})
	s.runKeepalive(true)
	if n := f.refreshCalls.Load(); n != 1 {
		t.Fatalf("定时续期应只续快过期的 1 个号, 实际 %d 次", n)
	}
	if expiring.AccessToken != "new" {
		t.Fatalf("快过期的号应被续期, token=%s", expiring.AccessToken)
	}
	if fresh.AccessToken != "old" {
		t.Fatalf("有效期充足的号不应被续期, token=%s", fresh.AccessToken)
	}
	s.RunKeepaliveNow() // 手动全量
	if n := f.refreshCalls.Load(); n != 3 {
		t.Fatalf("手动全量应两个号都续, 累计 %d 次", n)
	}
}

// 续期被明确永久拒绝（refresh token 已吊销 / 账号被禁）：立即禁用。
// 泛 12153 仍按连续 3 次阈值（见 TestRunKeepaliveSessionDeadDisables）。
func TestRunKeepaliveRevokedDisablesImmediately(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(401)
		w.Write([]byte(`{"code":12153,"msg":"12153:refresh token failed:idsvc token: invalid_grant: refresh token revoked (http 401)"}`))
	}))
	defer srv.Close()
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1})
	s := New(Config{Pool: p, Upstream: testUpstreamFor(srv)})
	s.runKeepalive(true)
	if st, _ := p.Status("u1"); !st.Disabled {
		t.Fatalf("refresh token 已吊销的号应立即禁用: %+v", st)
	}
}

// 续期被限流（429）：等一会儿重试一次，而不是直接失败留到明天。
func TestRunKeepaliveRateLimitedRetriesOnce(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(429)
			w.Write([]byte(`{"error_msg":"Too Many Requests"}`))
			return
		}
		w.Write([]byte(`{"code":0,"data":{"accessToken":"new","expiresIn":3600}}`))
	}))
	defer srv.Close()
	oldWait := keepaliveRateLimitWait
	keepaliveRateLimitWait = 0
	defer func() { keepaliveRateLimitWait = oldWait }()
	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1}
	p.Add(a)
	s := New(Config{Pool: p, Upstream: testUpstreamFor(srv)})
	s.RunKeepaliveNow()
	if n := calls.Load(); n != 2 {
		t.Fatalf("429 后应重试一次, 实际调用 %d 次", n)
	}
	if a.AccessToken != "new" {
		t.Fatalf("重试成功后 token 应更新, got %s", a.AccessToken)
	}
}
