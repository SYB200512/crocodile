package schedule

import (
	"context"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-redis/redis"
	"github.com/gorhill/cronexpr"
	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/schedule/shard"
	"google.golang.org/grpc"
)

// ---------- 公共测试辅助 ----------

var misfireTestNow = time.Date(2026, 1, 6, 12, 34, 56, 0, time.Local)

func misfireToml(extra string) string {
	return `
[schedule]
nodeid = "master-1"
nodes = ["master-1"]
shardcount = 256
nodevirtuals = 100
` + extra + `
[schedule.etcd]
enable = false
`
}

func misfireRedisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("CROCODILE_TEST_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	if err := c.Ping().Err(); err != nil {
		t.Skipf("redis not available at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func mustParseCron(t *testing.T, expr string) *cronexpr.Expression {
	t.Helper()
	e, err := cronexpr.Parse(expr)
	if err != nil {
		t.Fatalf("parse cron %q failed: %v", expr, err)
	}
	return e
}

// ---------- 1. 错过时刻计算（纯函数） ----------

func TestLastMissedPlan(t *testing.T) {
	cases := []struct {
		name    string
		cron    string
		now     time.Time
		horizon time.Duration
		want    time.Time
		found   bool
	}{
		{
			name: "每10分钟_取最近一次", cron: "*/10 * * * *", now: misfireTestNow, horizon: 24 * time.Hour,
			want: time.Date(2026, 1, 6, 12, 30, 0, 0, time.Local), found: true,
		},
		{
			name: "每小时整点", cron: "0 * * * *", now: misfireTestNow, horizon: 24 * time.Hour,
			want: time.Date(2026, 1, 6, 12, 0, 0, 0, time.Local), found: true,
		},
		{
			name: "每天9点", cron: "0 9 * * *", now: misfireTestNow, horizon: 24 * time.Hour,
			want: time.Date(2026, 1, 6, 9, 0, 0, 0, time.Local), found: true,
		},
		{
			name: "高频每秒_长停机窗口不能返回错误时刻", cron: "* * * * * * *", now: misfireTestNow, horizon: 24 * time.Hour,
			want: time.Date(2026, 1, 6, 12, 34, 56, 0, time.Local), found: true,
		},
		{
			name: "高频每分钟_24小时窗口", cron: "* * * * *", now: misfireTestNow, horizon: 24 * time.Hour,
			want: time.Date(2026, 1, 6, 12, 34, 0, 0, time.Local), found: true,
		},
		{
			name: "窗口内无计划时刻", cron: "0 0 1 1 *", now: misfireTestNow, horizon: 24 * time.Hour,
			found: false,
		},
		{
			name: "年度任务_窗口放大后可见", cron: "0 0 1 1 *", now: misfireTestNow, horizon: 7 * 24 * time.Hour,
			want: time.Date(2026, 1, 1, 0, 0, 0, 0, time.Local), found: true,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got, found := lastMissedPlan(mustParseCron(t, tc.cron), tc.now, tc.horizon)
			if found != tc.found {
				t.Fatalf("found = %v, want %v (got=%s)", found, tc.found, got)
			}
			if !tc.found {
				return
			}
			if !got.Equal(tc.want) {
				t.Fatalf("lastMissedPlan = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestCountMissedPlans(t *testing.T) {
	expr := mustParseCron(t, "*/10 * * * *")
	baseline := time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local)
	last := time.Date(2026, 1, 6, 12, 30, 0, 0, time.Local)
	n, exact := countMissedPlans(expr, baseline.UnixMilli(), last, misfireMissedCountCap)
	if !exact || n != 6 {
		t.Fatalf("countMissedPlans = (%d, %v), want (6, true)", n, exact)
	}
	n, exact = countMissedPlans(expr, baseline.UnixMilli(), last, 3)
	if exact || n != 3 {
		t.Fatalf("capped countMissedPlans = (%d, %v), want (3, false)", n, exact)
	}
}

func TestMisfireWatermarkCodec(t *testing.T) {
	wm := misfireWatermark{PlanTimeMs: 1767000000000, CronHash: 12345}
	raw := encodeMisfireWatermark(wm)
	got, ok := decodeMisfireWatermark(raw)
	if !ok || got != wm {
		t.Fatalf("decode(%q) = (%+v, %v), want %+v", raw, got, ok, wm)
	}
	for _, bad := range []string{"", "abc", "123", "0:1", ":1"} {
		if _, ok := decodeMisfireWatermark(bad); ok {
			t.Fatalf("decode(%q) should fail", bad)
		}
	}
	if cronExprHash("*/10 * * * *") == cronExprHash("*/5 * * * *") {
		t.Fatal("cron hash must differ for different expressions")
	}
	if cronExprHash("*/10  *  * * *") != cronExprHash("*/10 * * * *") {
		t.Fatal("cron hash must ignore redundant spaces")
	}
}

// ---------- 2. 配置校验 ----------

func TestMisfireConfigValidation(t *testing.T) {
	base := `
secrettoken = "token"
[server]
port = 8080
[server.db]
drivename = "mysql"
dsn = "root:crocodile@tcp(127.0.0.1:3306)/crocodile"
maxconn = 10
maxidle = 5
maxquerytime = "10s"
[server.redis]
addr = "127.0.0.1:6379"
`
	valid := []string{
		``,
		"misfirepolicy = \"skip\"\nmisfirehorizon = \"24h\"\nmisfirecatchupmaxperround = 200\nmisfirecatchupconcurrency = 4\nmisfirecatchupratepersecond = 20\nmisfirestartupdelay = \"10s\"\n",
		"misfirepolicy = \"catchup_once\"\nmisfirehorizon = \"1h\"\n",
	}
	for i, extra := range valid {
		loadCoreConfForTest(t, base+misfireToml(extra))
		if err := config.ValidateServerStartup(config.CoreConf); err != nil {
			t.Fatalf("valid case %d rejected: %v", i, err)
		}
	}

	invalid := map[string]string{
		"policy":      "misfirepolicy = \"catchup_all\"\n",
		"horizon":     "misfirehorizon = \"10s\"\n",
		"maxperround": "misfirecatchupmaxperround = -1\n",
		"concurrency": "misfirecatchupconcurrency = 1024\n",
		"rate":        "misfirecatchupratepersecond = -5\n",
		"startup":     "misfirestartupdelay = \"1h\"\n",
	}
	for name, extra := range invalid {
		loadCoreConfForTest(t, base+misfireToml(extra))
		err := config.ValidateServerStartup(config.CoreConf)
		if err == nil {
			t.Fatalf("invalid case %q accepted", name)
		}
		if !strings.Contains(strings.ToLower(err.Error()), "misfire") {
			t.Fatalf("invalid case %q error should mention misfire, got: %v", name, err)
		}
	}
}

// ---------- 3. 补跑引擎（Redis 水位 + 注入执行入口） ----------

type misfireCall struct {
	taskID string
	planMs int64
}

type misfireHarness struct {
	t                *testing.T
	s                *cacheSchedule2
	eng              *misfireEngine
	mu               sync.Mutex
	calls            []misfireCall
	advanceWatermark bool
	runErr           error
	cron             string
}

func newMisfireHarness(t *testing.T, cron string, ids []string, tomlExtra string) *misfireHarness {
	t.Helper()
	loadCoreConfForTest(t, misfireToml(tomlExtra))
	client := misfireRedisClient(t)

	s := &cacheSchedule2{ts: make(map[string]*task2, len(ids)), redis: client}
	for _, id := range ids {
		s.ts[id] = &task2{
			id:       id,
			name:     id,
			cronexpr: cron,
			expr:     mustParseCron(t, cron),
			canrun:   true,
			redis:    client,
		}
		_ = client.Del(misfireWatermarkKey(id)).Err()
	}
	h := &misfireHarness{t: t, s: s, advanceWatermark: true, cron: cron}
	s.misfireRunFunc = func(ctx context.Context, taskID string, planTimeMs int64) (*execution.RootExecution, error) {
		h.mu.Lock()
		h.calls = append(h.calls, misfireCall{taskID: taskID, planMs: planTimeMs})
		runErr := h.runErr
		advance := h.advanceWatermark
		h.mu.Unlock()
		if runErr != nil {
			return nil, runErr
		}
		if advance {
			// 与生产一致：Root 创建成功后由 createAndRunRoot 推进水位。
			s.setMisfireWatermark(taskID, misfireWatermark{PlanTimeMs: planTimeMs, CronHash: cronExprHash(cron)})
		}
		return &execution.RootExecution{RootExecutionID: "R-test-" + taskID, Status: execution.RootSucceeded}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	h.eng = &misfireEngine{
		s:      s,
		jobs:   make(chan misfireJob, misfireQueueCapacity()),
		stopCh: make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
		limit:  time.NewTicker(time.Millisecond),
	}
	t.Cleanup(func() {
		cancel()
		h.eng.limit.Stop()
		for _, id := range ids {
			_ = client.Del(misfireWatermarkKey(id)).Err()
		}
	})
	return h
}

func (h *misfireHarness) setWatermark(taskID string, planMs int64) {
	h.s.setMisfireWatermark(taskID, misfireWatermark{PlanTimeMs: planMs, CronHash: cronExprHash(h.cron)})
}

// drain 同步执行队列中的补跑任务（等价于 Worker 消费），便于确定性断言。
func (h *misfireHarness) drain() {
	for {
		select {
		case job := <-h.eng.jobs:
			h.eng.runJob(job)
		default:
			return
		}
	}
}

func (h *misfireHarness) roundAt(now time.Time) {
	h.eng.scanRoundAt(now)
	h.drain()
}

func (h *misfireHarness) callCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.calls)
}

func (h *misfireHarness) snapshotCalls() []misfireCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]misfireCall, len(h.calls))
	copy(out, h.calls)
	return out
}

func TestMisfireSkipPolicyCreatesNoCatchup(t *testing.T) {
	h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-skip"}, `misfirepolicy = "skip"`)
	h.setWatermark("mf-skip", time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli())
	h.roundAt(misfireTestNow)
	if n := h.callCount(); n != 0 {
		t.Fatalf("skip policy dispatched %d catchups, want 0", n)
	}
}

func TestMisfireCatchupOnceOnlyLastMissedPlan(t *testing.T) {
	h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-once"}, `misfirepolicy = "catchup_once"`)
	h.setWatermark("mf-once", time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli())
	h.roundAt(misfireTestNow)

	calls := h.snapshotCalls()
	if len(calls) != 1 {
		t.Fatalf("catchup_once dispatched %d catchups, want 1", len(calls))
	}
	wantPlan := time.Date(2026, 1, 6, 12, 30, 0, 0, time.Local).UnixMilli()
	if calls[0].planMs != wantPlan {
		t.Fatalf("catchup plan = %d, want last missed %d", calls[0].planMs, wantPlan)
	}
}

func TestMisfireIdempotentAcrossRoundsAndRestarts(t *testing.T) {
	h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-idem"}, `misfirepolicy = "catchup_once"`)
	base := time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli()
	h.setWatermark("mf-idem", base)
	h.roundAt(misfireTestNow)
	h.roundAt(misfireTestNow.Add(30 * time.Second))
	h.roundAt(misfireTestNow.Add(5 * time.Minute))
	if n := h.callCount(); n != 1 {
		t.Fatalf("repeated rounds dispatched %d catchups, want 1", n)
	}
}

func TestMisfireCrashWindowRecomputesSamePlan(t *testing.T) {
	// 模拟「Root 已创建但水位未写入」：执行入口不回写水位。
	h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-crash"}, `misfirepolicy = "catchup_once"`)
	h.setWatermark("mf-crash", time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli())
	h.advanceWatermark = false
	h.roundAt(misfireTestNow)
	h.roundAt(misfireTestNow)

	calls := h.snapshotCalls()
	if len(calls) != 2 {
		t.Fatalf("dispatched %d catchups, want 2 (same plan recomputed)", len(calls))
	}
	if calls[0].planMs != calls[1].planMs {
		t.Fatalf("recomputed plan mismatch: %d vs %d", calls[0].planMs, calls[1].planMs)
	}
}

func TestMisfireCronChangedRebaselines(t *testing.T) {
	h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-cron"}, `misfirepolicy = "catchup_once"`)
	// 水位来自旧表达式（*/5），当前表达式为 */10。
	h.s.setMisfireWatermark("mf-cron", misfireWatermark{
		PlanTimeMs: time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli(),
		CronHash:   cronExprHash("*/5 * * * *"),
	})
	h.roundAt(misfireTestNow)
	if n := h.callCount(); n != 0 {
		t.Fatalf("cron change dispatched %d catchups, want 0", n)
	}
	wm, ok := h.s.getMisfireWatermark("mf-cron")
	if !ok || wm.CronHash != cronExprHash("*/10 * * * *") {
		t.Fatalf("watermark not rebaselined: %+v (ok=%v)", wm, ok)
	}
	// 重基后下一轮不应再报告变更、也不应补跑。
	h.roundAt(misfireTestNow)
	if n := h.callCount(); n != 0 {
		t.Fatalf("after rebaseline dispatched %d catchups, want 0", n)
	}
}

func TestMisfireBudgetDeferralContinuesNextRounds(t *testing.T) {
	ids := make([]string, 0, 20)
	for i := 0; i < 20; i++ {
		ids = append(ids, fmtTaskID(i))
	}
	h := newMisfireHarness(t, "*/10 * * * *", ids, `misfirepolicy = "catchup_once"
misfirecatchupmaxperround = 5
`)
	base := time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli()
	for _, id := range ids {
		h.setWatermark(id, base)
	}
	perRound := make([]int, 0, 8)
	for round := 0; round < 6; round++ {
		before := h.callCount()
		h.roundAt(misfireTestNow)
		perRound = append(perRound, h.callCount()-before)
	}
	for i, n := range perRound {
		if n > 5 {
			t.Fatalf("round %d dispatched %d catchups, want <= 5", i, n)
		}
	}
	if n := h.callCount(); n != 20 {
		t.Fatalf("total catchups = %d, want 20 (deferred tasks must not be dropped); perRound=%v", n, perRound)
	}
}

func TestMisfireQueueFullDefersWithoutLoss(t *testing.T) {
	ids := make([]string, 0, 10)
	for i := 0; i < 10; i++ {
		ids = append(ids, fmtTaskID(i))
	}
	h := newMisfireHarness(t, "*/10 * * * *", ids, `misfirepolicy = "catchup_once"
misfirecatchupmaxperround = 4
misfirecatchupconcurrency = 1
`)
	base := time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli()
	for _, id := range ids {
		h.setWatermark(id, base)
	}
	// 不消费队列：容量 4 的队列写满后必须显式延后，而不是阻塞或丢弃。
	h.eng.scanRoundAt(misfireTestNow)
	if depth := len(h.eng.jobs); depth != 4 {
		t.Fatalf("queue depth = %d, want 4 (bounded)", depth)
	}
	if n := h.callCount(); n != 0 {
		t.Fatalf("jobs executed before drain: %d", n)
	}
	for round := 0; round < 4 && h.callCount() < 10; round++ {
		h.drain()
		h.eng.scanRoundAt(misfireTestNow)
	}
	h.drain()
	if n := h.callCount(); n != 10 {
		t.Fatalf("total catchups = %d, want 10 (queue full must defer, not drop)", n)
	}
}

func TestMisfireOwnershipLostStopsProcessing(t *testing.T) {
	h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-own"}, `misfirepolicy = "catchup_once"`)
	h.setWatermark("mf-own", time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli())

	sh, err := shard.NewSharder(shard.Config{NodeID: "master-1", Nodes: []string{"master-1", "master-2"}, ShardCount: 256, NodeVirtuals: 100})
	if err != nil {
		t.Fatalf("new sharder: %v", err)
	}
	h.s.own = &ownershipManager{sharderRef: sh, ownedMap: map[int]bool{}, epochMap: map[int]uint64{}}

	h.roundAt(misfireTestNow)
	if n := h.callCount(); n != 0 {
		t.Fatalf("catchup dispatched %d while owning no shard, want 0", n)
	}
}

func TestMisfireLegacyAndIngressGates(t *testing.T) {
	t.Run("legacy", func(t *testing.T) {
		h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-legacy"}, `misfirepolicy = "catchup_once"
legacyexecutionpath = true
`)
		h.setWatermark("mf-legacy", time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli())
		h.roundAt(misfireTestNow)
		if n := h.callCount(); n != 0 {
			t.Fatalf("legacy path dispatched %d catchups, want 0", n)
		}
	})
	t.Run("ingress_paused", func(t *testing.T) {
		h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-pause"}, `misfirepolicy = "catchup_once"
disablenewexecution = true
`)
		h.setWatermark("mf-pause", time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli())
		h.roundAt(misfireTestNow)
		if n := h.callCount(); n != 0 {
			t.Fatalf("paused ingress dispatched %d catchups, want 0", n)
		}
	})
}

func TestMisfireRateAndBudgetUnder1000Tasks(t *testing.T) {
	ids := make([]string, 0, 1000)
	for i := 0; i < 1000; i++ {
		ids = append(ids, fmtTaskID(i))
	}
	h := newMisfireHarness(t, "*/10 * * * *", ids, `misfirepolicy = "catchup_once"
misfirecatchupmaxperround = 50
misfirecatchupratepersecond = 1000
`)
	base := time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli()
	for _, id := range ids {
		h.setWatermark(id, base)
	}
	start := time.Now()
	h.roundAt(misfireTestNow)
	elapsed := time.Since(start)
	if n := h.callCount(); n != 50 {
		t.Fatalf("first round dispatched %d catchups, want 50 (bounded by maxperround)", n)
	}
	if elapsed > 30*time.Second {
		t.Fatalf("bounded round took %s", elapsed)
	}
	// 后续轮次继续处理剩余任务。
	for round := 0; round < 3; round++ {
		h.roundAt(misfireTestNow)
	}
	if n := h.callCount(); n != 200 {
		t.Fatalf("after 4 rounds dispatched %d, want 200", n)
	}
}

func TestMisfireRateLimitEnforced(t *testing.T) {
	ids := make([]string, 0, 10)
	for i := 0; i < 10; i++ {
		ids = append(ids, fmtTaskID(i))
	}
	h := newMisfireHarness(t, "*/10 * * * *", ids, `misfirepolicy = "catchup_once"
misfirecatchupmaxperround = 50
misfirecatchupratepersecond = 10
`)
	h.eng.limit.Stop()
	h.eng.limit = time.NewTicker(100 * time.Millisecond)
	base := time.Date(2026, 1, 6, 11, 34, 0, 0, time.Local).UnixMilli()
	for _, id := range ids {
		h.setWatermark(id, base)
	}
	start := time.Now()
	h.roundAt(misfireTestNow)
	elapsed := time.Since(start)
	if n := h.callCount(); n != 10 {
		t.Fatalf("dispatched %d, want 10", n)
	}
	// 10 次补跑按 10/s 限速，至少需要 ~0.9s。
	if elapsed < 800*time.Millisecond {
		t.Fatalf("rate limit not enforced: 10 catchups took %s", elapsed)
	}
}

func TestMisfireShutdownStopsWorkers(t *testing.T) {
	loadCoreConfForTest(t, misfireToml(`misfirepolicy = "catchup_once"
misfirestartupdelay = "30s"
`))
	client := misfireRedisClient(t)
	s := &cacheSchedule2{ts: map[string]*task2{}, redis: client}
	before := runtime.NumGoroutine()
	s.startMisfireRecovery()
	afterStart := runtime.NumGoroutine()
	// 固定开销：1 个扫描协程 + misfirecatchupconcurrency 个补跑 Worker，与任务数量无关。
	if delta := afterStart - before; delta > 1+misfireConcurrency() {
		t.Fatalf("misfire engine started %d goroutines, want <= %d", delta, 1+misfireConcurrency())
	}

	// startMisfireRecovery 会在启动延迟窗口内等待，Shutdown 必须能立即中断并等待退出。
	done := make(chan struct{})
	go func() {
		s.stopMisfireRecovery()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stopMisfireRecovery did not return while waiting for startup delay")
	}
	// 重复调用必须幂等且不阻塞。
	s.stopMisfireRecovery()
	if got := atomic.LoadInt64(&s.mf.ledgerBudget); got != 0 {
		t.Fatalf("ledger budget mutated by shutdown: %d", got)
	}
	// Shutdown 之后补跑协程与 Worker 全部退出（无残留 goroutine）。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutines after shutdown = %d, want <= %d", runtime.NumGoroutine(), before+1)
}

// fmtTaskID 生成稳定排序的任务 ID。
func fmtTaskID(i int) string {
	return "mf-" + pad(i)
}

func pad(i int) string {
	const digits = "0123456789"
	if i < 10 {
		return "000" + string(digits[i])
	}
	if i < 100 {
		return "00" + string(digits[i/10]) + string(digits[i%10])
	}
	if i < 1000 {
		return "0" + string(digits[i/100]) + string(digits[i/10%10]) + string(digits[i%10])
	}
	return "9999"
}

// ---------- 4. 真实 MySQL 台账 / 唯一约束 / Fencing ----------

type misfireDBHarness struct {
	t    *testing.T
	s    *cacheSchedule2
	eng  *misfireEngine
	cron string
	conn *grpc.ClientConn
}

func newMisfireDBHarness(t *testing.T, tomlExtra string) *misfireDBHarness {
	t.Helper()
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	loadCoreConfForTest(t, misfireToml("misfirepolicy = \"catchup_once\"\n"+tomlExtra))

	client := misfireRedisClient(t)
	fake := &fakeMasterWorker{}
	conn := startFakeMasterWorker(t, fake)

	s := &cacheSchedule2{ts: map[string]*task2{}, redis: client, newExecutor: func() *MasterExecutor { return p5MasterExecutor(conn) }}
	cron := "*/10 * * * *"
	s.ts["100"] = &task2{id: "100", name: "misfire-db", cronexpr: cron, expr: mustParseCron(t, cron), canrun: true, redis: client}
	old := Cron2
	Cron2 = s

	ctx, cancel := context.WithCancel(context.Background())
	eng := &misfireEngine{
		s: s, jobs: make(chan misfireJob, misfireQueueCapacity()), stopCh: make(chan struct{}),
		ctx: ctx, cancel: cancel, limit: time.NewTicker(time.Millisecond),
	}
	t.Cleanup(func() {
		cancel()
		eng.limit.Stop()
		_ = client.Del(misfireWatermarkKey("100")).Err()
		Cron2 = old
	})
	misfireDBReset(t)
	return &misfireDBHarness{t: t, s: s, eng: eng, cron: cron, conn: conn}
}

// restartEngine 模拟 Master 重启：丢弃旧引擎状态（内存游标/协程），只保留 Redis 与 MySQL。
func (h *misfireDBHarness) restartEngine() {
	h.eng.limit.Stop()
	h.eng.cancel()
	ctx, cancel := context.WithCancel(context.Background())
	eng := &misfireEngine{
		s: h.s, jobs: make(chan misfireJob, misfireQueueCapacity()), stopCh: make(chan struct{}),
		ctx: ctx, cancel: cancel, limit: time.NewTicker(time.Millisecond),
	}
	h.eng = eng
	h.t.Cleanup(func() {
		cancel()
		eng.limit.Stop()
	})
}

func (h *misfireDBHarness) setWatermark(planMs int64) {
	h.s.setMisfireWatermark("100", misfireWatermark{PlanTimeMs: planMs, CronHash: cronExprHash(h.cron)})
}

func (h *misfireDBHarness) roundAt(now time.Time) {
	h.eng.scanRoundAt(now)
	for {
		select {
		case job := <-h.eng.jobs:
			h.eng.runJob(job)
		default:
			return
		}
	}
}

func misfireDBReset(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "DELETE FROM crocodile_node_execution WHERE task_id = '100'"); err != nil {
		t.Fatalf("clean node execution: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "DELETE FROM crocodile_task_execution WHERE task_id = '100'"); err != nil {
		t.Fatalf("clean root execution: %v", err)
	}
}

func misfireAutoRoots(t *testing.T) (plans []int64, planTimes map[int64]string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn: %v", err)
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx,
		"SELECT plan_time_ms, status FROM crocodile_task_execution WHERE task_id = '100' AND trigger_type = 'auto' ORDER BY plan_time_ms")
	if err != nil {
		t.Fatalf("query auto roots: %v", err)
	}
	defer rows.Close()
	planTimes = map[int64]string{}
	for rows.Next() {
		var plan int64
		var status string
		if err := rows.Scan(&plan, &status); err != nil {
			t.Fatalf("scan auto root: %v", err)
		}
		plans = append(plans, plan)
		planTimes[plan] = status
	}
	return plans, planTimes
}

func misfireMaxDispatchAttempt(t *testing.T) int {
	t.Helper()
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn: %v", err)
	}
	defer conn.Close()
	var attempt int
	err = conn.QueryRowContext(ctx,
		"SELECT COALESCE(MAX(dispatch_attempt), 0) FROM crocodile_node_execution WHERE task_id = '100'").Scan(&attempt)
	if err != nil {
		t.Fatalf("query node dispatch attempt: %v", err)
	}
	return attempt
}

func TestMisfireDBCatchupCreatesSingleRootForLastPlan(t *testing.T) {
	h := newMisfireDBHarness(t, "")
	now := time.Now()
	h.setWatermark(now.Add(-35 * time.Minute).UnixMilli())
	h.roundAt(now)

	plans, status := misfireAutoRoots(t)
	// 停机 35 分钟：最近一次错过的计划时刻就是 now 之前最后一个 10 分钟边界。
	wantPlan := now.Truncate(10 * time.Minute).UnixMilli()
	if len(plans) != 1 {
		t.Fatalf("auto roots = %v, want exactly 1", plans)
	}
	if plans[0] != wantPlan {
		t.Fatalf("catchup plan = %d, want %d (last missed)", plans[0], wantPlan)
	}
	if status[plans[0]] != string(execution.RootSucceeded) {
		t.Fatalf("catchup root status = %s, want %s", status[plans[0]], execution.RootSucceeded)
	}
	// Root 创建事务提交后必须推进水位（createAndRunRoot 钩子）。
	wm, ok := h.s.getMisfireWatermark("100")
	if !ok || wm.PlanTimeMs != wantPlan {
		t.Fatalf("watermark = %+v (ok=%v), want plan %d", wm, ok, wantPlan)
	}
}

func TestMisfireDBLedgerPreventsDuplicateAfterWatermarkLoss(t *testing.T) {
	h := newMisfireDBHarness(t, "")
	now := time.Now()
	h.setWatermark(now.Add(-35 * time.Minute).UnixMilli())
	h.roundAt(now)
	plans, _ := misfireAutoRoots(t)
	if len(plans) != 1 {
		t.Fatalf("auto roots = %v, want 1", plans)
	}
	attemptBefore := misfireMaxDispatchAttempt(t)

	// 模拟「Root 已提交但水位未写入/丢失」：删除水位后重新恢复。
	_ = h.s.redis.Del(misfireWatermarkKey("100")).Err()
	h.roundAt(now)
	plans, _ = misfireAutoRoots(t)
	if len(plans) != 1 {
		t.Fatalf("after watermark loss auto roots = %v, want 1 (ledger baseline prevents duplicate)", plans)
	}

	// 水位倒退到更早时刻：仍会产生同一计划时刻的候选，但唯一约束必须去重且不重复执行。
	h.setWatermark(plans[0] - 10*60*1000)
	h.roundAt(now)
	plans, _ = misfireAutoRoots(t)
	if len(plans) != 1 {
		t.Fatalf("after stale watermark auto roots = %v, want 1 (idempotency key dedupe)", plans)
	}
	if attemptAfter := misfireMaxDispatchAttempt(t); attemptAfter != attemptBefore {
		t.Fatalf("node dispatch_attempt = %d, want unchanged %d (no re-execution)", attemptAfter, attemptBefore)
	}
}

func TestMisfireDBNoBaselineForNewTask(t *testing.T) {
	h := newMisfireDBHarness(t, "")
	// 无 Root 台账、无 Redis 水位：属于新任务，不得补跑创建之前的时间。
	_ = h.s.redis.Del(misfireWatermarkKey("100")).Err()
	h.roundAt(time.Now())
	plans, _ := misfireAutoRoots(t)
	if len(plans) != 0 {
		t.Fatalf("auto roots = %v, want 0 for task without baseline", plans)
	}
	if _, ok := h.s.getMisfireWatermark("100"); ok {
		t.Fatal("watermark must not be created for task without baseline")
	}
}

func TestMisfireDBConcurrentRecoverySamePlan(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	loadCoreConfForTest(t, misfireToml(""))
	fake := &fakeMasterWorker{}
	conn := startFakeMasterWorker(t, fake)
	misfireDBReset(t)

	plan := time.Now().Add(-15 * time.Minute).Truncate(time.Minute).UnixMilli()
	execs := []*MasterExecutor{p5MasterExecutor(conn), p5MasterExecutor(conn)}
	var wg sync.WaitGroup
	for _, e := range execs {
		e := e
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.RunAutoRoot(context.Background(), "100", plan); err != nil {
				t.Logf("concurrent RunAutoRoot error: %v", err)
			}
		}()
	}
	wg.Wait()

	plans, _ := misfireAutoRoots(t)
	if len(plans) != 1 {
		t.Fatalf("concurrent recovery created %d roots (%v), want 1", len(plans), plans)
	}
	if plans[0] != plan {
		t.Fatalf("root plan = %d, want %d", plans[0], plan)
	}
}

func TestMisfireDBOwnershipGuardRejectsStaleMaster(t *testing.T) {
	h := newMisfireDBHarness(t, "")
	sh, err := shard.NewSharder(shard.Config{NodeID: "master-1", Nodes: []string{"master-1", "master-2"}, ShardCount: 256, NodeVirtuals: 100})
	if err != nil {
		t.Fatalf("new sharder: %v", err)
	}
	// 该 Master 不持有任何分片：补跑必须被 Fencing/所有权守卫拒绝，且不创建 Root。
	h.s.own = &ownershipManager{sharderRef: sh, ownedMap: map[int]bool{}, epochMap: map[int]uint64{}}
	now := time.Now()
	h.setWatermark(now.Add(-35 * time.Minute).UnixMilli())
	h.roundAt(now)

	plans, _ := misfireAutoRoots(t)
	if len(plans) != 0 {
		t.Fatalf("stale master created roots %v, want 0", plans)
	}
}

// ---------- 5. 补充核查：水位一致性 / Cron 指纹持久化 / 零值配置 ----------

// misfireLastBoundaryBefore 返回不晚于 now 的最后一个计划时刻（测试期望值计算用）。
func misfireLastBoundaryBefore(expr *cronexpr.Expression, now time.Time) time.Time {
	var last time.Time
	for t := now.Add(-48 * time.Hour); ; {
		next := expr.Next(t)
		if next.IsZero() || next.After(now) {
			return last
		}
		last = next
		t = next
	}
}

func misfireDBTaskVersion(t *testing.T) int64 {
	t.Helper()
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn: %v", err)
	}
	defer conn.Close()
	var version int64
	if err := conn.QueryRowContext(ctx,
		"SELECT version FROM crocodile_task WHERE id = '100'").Scan(&version); err != nil {
		t.Fatalf("query task version: %v", err)
	}
	return version
}

// misfireDBSetTaskCron 更新真实任务表的 Cron 表达式；bump=true 同时 version+1
// （与 model.ChangeTaskWithVersion 在同一事务内完成的版本递增保持一致）。
func misfireDBSetTaskCron(t *testing.T, cron string, bump bool) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn: %v", err)
	}
	defer conn.Close()
	query := "UPDATE crocodile_task SET cronExpr = ? WHERE id = '100'"
	if bump {
		query = "UPDATE crocodile_task SET cronExpr = ?, version = version + 1 WHERE id = '100'"
	}
	if _, err := conn.ExecContext(ctx, query, cron); err != nil {
		t.Fatalf("update task cron: %v", err)
	}
}

// switchCron 同步修改内存任务与真实任务表（模拟运行期 UpdateTask 生效后的状态）。
func (h *misfireDBHarness) switchCron(cron string, bump bool) {
	h.t.Helper()
	task, ok := h.s.ts["100"]
	if !ok {
		h.t.Fatal("task 100 missing in cache")
	}
	task.Lock()
	task.cronexpr = cron
	task.expr = mustParseCron(h.t, cron)
	task.Unlock()
	h.cron = cron
	misfireDBSetTaskCron(h.t, cron, bump)
}

// TestMisfireDBStaleWatermarkConvergesToLedger 验证问题 1：
// Redis 水位落后于 MySQL 台账（Root 已提交但水位 SET 失败、旧水位残留）时，
// 恢复引擎必须发现落后、不重复执行、并把水位纠正到台账权威值，且不永久阻塞后续补跑。
func TestMisfireDBStaleWatermarkConvergesToLedger(t *testing.T) {
	h := newMisfireDBHarness(t, "")
	expr := mustParseCron(t, h.cron)
	now := time.Now().Add(-45 * time.Minute)
	t2 := misfireLastBoundaryBefore(expr, now) // 台账中已存在的计划时刻
	t1 := t2.Add(-20 * time.Minute)            // Redis 中残留的旧水位（T1 < T2）

	// 1) Redis 先写入旧水位 T1。
	h.setWatermark(t1.UnixMilli())
	if wm, ok := h.s.getMisfireWatermark("100"); !ok || wm.PlanTimeMs != t1.UnixMilli() {
		t.Fatalf("seed watermark = %+v (ok=%v), want %d", wm, ok, t1.UnixMilli())
	}

	// 2) T2 的 Root 通过真实事务创建，但创建后水位写入通道不可用（SET 失败），
	//    Redis 仍保留 T1 —— 与「Root 已提交、水位未推进」的崩溃窗口完全一致。
	client := h.s.redis
	h.s.redis = nil
	if _, err := p5MasterExecutor(h.conn).RunAutoRoot(context.Background(), "100", t2.UnixMilli()); err != nil {
		t.Fatalf("create T2 root: %v", err)
	}
	h.s.redis = client

	plans, status := misfireAutoRoots(t)
	if len(plans) != 1 || plans[0] != t2.UnixMilli() {
		t.Fatalf("auto roots = %v, want [%d]", plans, t2.UnixMilli())
	}
	if status[plans[0]] != string(execution.RootSucceeded) {
		t.Fatalf("T2 root status = %s, want %s", status[plans[0]], execution.RootSucceeded)
	}
	if wm, ok := h.s.getMisfireWatermark("100"); !ok || wm.PlanTimeMs != t1.UnixMilli() {
		t.Fatalf("watermark = %+v (ok=%v), want stale T1 %d", wm, ok, t1.UnixMilli())
	}
	attemptBefore := misfireMaxDispatchAttempt(t)

	// 3) 再次启动恢复引擎（新引擎实例，内存状态全部丢弃）。
	h.restartEngine()
	h.roundAt(now)

	// 4) 必须收敛到台账：不新增 Root、不重复执行节点、水位被纠正为 T2。
	plans, _ = misfireAutoRoots(t)
	if len(plans) != 1 || plans[0] != t2.UnixMilli() {
		t.Fatalf("after stale-watermark recovery auto roots = %v, want only T2 %d", plans, t2.UnixMilli())
	}
	if got := misfireMaxDispatchAttempt(t); got != attemptBefore {
		t.Fatalf("node dispatch_attempt = %d, want unchanged %d (no duplicate execution)", got, attemptBefore)
	}
	wm, ok := h.s.getMisfireWatermark("100")
	if !ok || wm.PlanTimeMs != t2.UnixMilli() {
		t.Fatalf("watermark after recovery = %+v (ok=%v), want converged T2 %d", wm, ok, t2.UnixMilli())
	}

	// 5) 后续计划时刻不被永久阻塞：越过下一个计划时刻后必须继续补跑。
	now2 := now.Add(20 * time.Minute)
	t3 := misfireLastBoundaryBefore(expr, now2)
	if !t3.After(t2) {
		t.Fatalf("test window invalid: t3=%v not after t2=%v", t3, t2)
	}
	h.roundAt(now2)
	plans, _ = misfireAutoRoots(t)
	if len(plans) != 2 || plans[0] != t2.UnixMilli() || plans[1] != t3.UnixMilli() {
		t.Fatalf("auto roots after next plan = %v, want [%d %d]", plans, t2.UnixMilli(), t3.UnixMilli())
	}
	if wm, _ := h.s.getMisfireWatermark("100"); wm.PlanTimeMs != t3.UnixMilli() {
		t.Fatalf("watermark = %d, want %d", wm.PlanTimeMs, t3.UnixMilli())
	}
}

// TestMisfireDBCronChangeWithoutRedisUsesTaskVersion 验证问题 2：
// Cron 指纹只存在于 Redis 水位中；Redis 全丢时必须依靠 MySQL 持久化的
// crocodile_task.version 与 Root 台账的 task_version 判断定义是否变更，
// 不能用新表达式回算旧窗口。
func TestMisfireDBCronChangeWithoutRedisUsesTaskVersion(t *testing.T) {
	const cronA = "0 * * * *"   // 原表达式：每小时整点
	const cronB = "*/5 * * * *" // 停机期间改为：每 5 分钟
	exprA := mustParseCron(t, cronA)
	exprB := mustParseCron(t, cronB)

	now1 := time.Now().Add(-45 * time.Minute)
	t2 := misfireLastBoundaryBefore(exprA, now1) // A 的最近一个计划时刻
	now2 := t2.Add(27 * time.Minute)              // A 下无新计划时刻，B 下有 t2+25m

	// prepare 建立「A 表达式 + T2 Root」的基线，然后模拟 Redis 全丢 + Cron 改为 B。
	// 返回的 version 是基线阶段的任务定义版本（T2 Root 冻结的版本一致）。
	prepare := func(t *testing.T, bumpVersion bool) (*misfireDBHarness, int64) {
		h := newMisfireDBHarness(t, "")
		h.switchCron(cronA, false)
		h.setWatermark(t2.Add(-3 * time.Hour).UnixMilli())
		h.roundAt(now1)
		plans, _ := misfireAutoRoots(t)
		if len(plans) != 1 || plans[0] != t2.UnixMilli() {
			t.Fatalf("baseline roots = %v, want [%d]", plans, t2.UnixMilli())
		}
		if wm, _ := h.s.getMisfireWatermark("100"); wm.PlanTimeMs != t2.UnixMilli() {
			t.Fatalf("baseline watermark = %d, want %d", wm.PlanTimeMs, t2.UnixMilli())
		}
		verBefore := misfireDBTaskVersion(t)
		// Redis 水位与 Cron 指纹全部丢失。
		if err := h.s.redis.Del(misfireWatermarkKey("100")).Err(); err != nil {
			t.Fatalf("drop watermark: %v", err)
		}
		h.switchCron(cronB, bumpVersion)
		return h, verBefore
	}

	t.Run("cron_changed_skips_catchup", func(t *testing.T) {
		h, verBefore := prepare(t, true)
		if got, want := misfireDBTaskVersion(t), verBefore+1; got != want {
			t.Fatalf("task version = %d, want %d (ChangeTaskWithVersion bumps version)", got, want)
		}
		h.restartEngine()
		h.roundAt(now2)

		plans, _ := misfireAutoRoots(t)
		if len(plans) != 1 || plans[0] != t2.UnixMilli() {
			t.Fatalf("cron change after Redis loss created %v, want only %d (must not backfill with new expr)",
				plans, t2.UnixMilli())
		}
		if wm, ok := h.s.getMisfireWatermark("100"); !ok || wm.PlanTimeMs != now2.UnixMilli() {
			t.Fatalf("watermark after rebaseline = %+v (ok=%v), want %d", wm, ok, now2.UnixMilli())
		}

		// 重基之后按新表达式正常补跑，不被永久阻塞。
		now3 := t2.Add(41 * time.Minute)
		t4 := misfireLastBoundaryBefore(exprB, now3)
		h.roundAt(now3)
		plans, _ = misfireAutoRoots(t)
		if len(plans) != 2 || plans[1] != t4.UnixMilli() {
			t.Fatalf("auto roots after rebaseline = %v, want [%d %d]", plans, t2.UnixMilli(), t4.UnixMilli())
		}
	})

	t.Run("fingerprint_detects_cron_change_without_version_bump", func(t *testing.T) {
		h, verBefore := prepare(t, false)
		if got := misfireDBTaskVersion(t); got != verBefore {
			t.Fatalf("task version = %d, want unchanged %d", got, verBefore)
		}
		h.restartEngine()
		h.roundAt(now2)
		// 判定依据是台账冻结的 Cron 指纹而不是 task.version：即使版本未变，
		// 也不得按新表达式 B 把 t2+25m 当作错过时刻补跑。
		wrongPlan := t2.Add(25 * time.Minute)
		plans, _ := misfireAutoRoots(t)
		if len(plans) != 1 || plans[0] != t2.UnixMilli() {
			t.Fatalf("roots = %v, want only %d (must not create %d with new expression)",
				plans, t2.UnixMilli(), wrongPlan.UnixMilli())
		}
	})
}

// TestMisfireZeroValueConfigUsesDefaults 验证问题 3：0 表示「取默认值」而非「禁用」，
// 服务可以正常启动且补跑链路有 Worker、有令牌、能推进水位。
func TestMisfireZeroValueConfigUsesDefaults(t *testing.T) {
	base := `
secrettoken = "token"
[server]
port = 8080
[server.db]
drivename = "mysql"
dsn = "root:crocodile@tcp(127.0.0.1:3306)/crocodile"
maxconn = 10
maxidle = 5
maxquerytime = "10s"
[server.redis]
addr = "127.0.0.1:6379"
`
	loadCoreConfForTest(t, base+misfireToml(""))
	sched := config.CoreConf.Schedule
	if sched.MisfireCatchupMaxPerRound != 0 || sched.MisfireCatchupConcurrency != 0 ||
		sched.MisfireCatchupRatePerSecond != 0 || sched.MisfireHorizon.Duration != 0 ||
		sched.MisfireStartupDelay.Duration != 0 {
		t.Fatalf("zero-value config not applied: %+v", sched)
	}
	// 零值组合必须允许启动。
	if err := config.ValidateServerStartup(config.CoreConf); err != nil {
		t.Fatalf("zero-value config rejected: %v", err)
	}
	// 访问器把 0 视为默认值：不存在「0 个 Worker / 0 令牌 / 除零」。
	if got := misfireMaxPerRound(); got != 200 {
		t.Fatalf("maxperround = %d, want default 200", got)
	}
	if got := misfireConcurrency(); got != 4 {
		t.Fatalf("concurrency = %d, want default 4", got)
	}
	if got := misfireRatePerSecond(); got <= 0 || got != 20 {
		t.Fatalf("rate = %d, want default 20 (>0)", got)
	}
	if got := misfireQueueCapacity(); got != 200 {
		t.Fatalf("queue capacity = %d, want 200", got)
	}
	if got := misfireHorizon(); got != 24*time.Hour {
		t.Fatalf("horizon = %v, want 24h", got)
	}
	if got := misfireStartupDelay(); got != 10*time.Second {
		t.Fatalf("startup delay = %v, want 10s", got)
	}

	// 行为：零值配置下补跑照常发生（0 不是禁用；禁用只能通过 policy=skip）。
	h := newMisfireHarness(t, "*/10 * * * *", []string{"mf-zero"}, `misfirepolicy = "catchup_once"`)
	h.setWatermark("mf-zero", misfireTestNow.Add(-35*time.Minute).UnixMilli())
	h.roundAt(misfireTestNow)
	calls := h.snapshotCalls()
	if len(calls) != 1 {
		t.Fatalf("zero-value config produced %d catchup calls, want 1", len(calls))
	}
	if want := misfireTestNow.Truncate(10 * time.Minute).UnixMilli(); calls[0].planMs != want {
		t.Fatalf("catchup plan = %d, want %d", calls[0].planMs, want)
	}
}

// ---------- 6. TaskVersion 与 Cron 变更区分（真实 MySQL） ----------

// misfireDBTouchNonCron 只修改非 Cron 字段并递增 version，
// 与 model.ChangeTaskWithVersion 修改超时/任务数据时的效果一致。
func misfireDBTouchNonCron(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx,
		"UPDATE crocodile_task SET timeout = timeout + 1, version = version + 1 WHERE id = '100'"); err != nil {
		t.Fatalf("touch non-cron config: %v", err)
	}
}

// misfireDBSetCronFingerprint 覆写台账中的 Cron 指纹（空串用于模拟本次改造前的历史 Root）。
func misfireDBSetCronFingerprint(t *testing.T, fingerprint string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx,
		"UPDATE crocodile_task_execution SET cron_fingerprint = ? WHERE task_id = '100' AND trigger_type = 'auto'",
		fingerprint); err != nil {
		t.Fatalf("set cron fingerprint: %v", err)
	}
}

// setupCronBaseline 建立「Cron=A + 唯一 T2 Root」的基线，返回 T2（A 的计划时刻）。
func (h *misfireDBHarness) setupCronBaseline(t *testing.T, cronA string) time.Time {
	t.Helper()
	h.switchCron(cronA, false)
	exprA := mustParseCron(t, cronA)
	t2 := misfireLastBoundaryBefore(exprA, time.Now().Add(-3*time.Hour))
	h.setWatermark(t2.Add(-3 * time.Hour).UnixMilli())
	h.roundAt(t2.Add(5 * time.Minute))
	plans, _ := misfireAutoRoots(t)
	if len(plans) != 1 || plans[0] != t2.UnixMilli() {
		t.Fatalf("baseline roots = %v, want [%d]", plans, t2.UnixMilli())
	}
	return t2
}

// dropWatermarkAndRestart 模拟 Redis 水位与 Cron 指纹全部丢失后 Master 重启。
func (h *misfireDBHarness) dropWatermarkAndRestart(t *testing.T) {
	t.Helper()
	if err := h.s.redis.Del(misfireWatermarkKey("100")).Err(); err != nil {
		t.Fatalf("drop watermark: %v", err)
	}
	h.restartEngine()
}

// TestMisfireDBCronFingerprintVersusTaskVersion 核查「用 task.version 判断 Cron 变更」
// 是否会误跳过：非 Cron 配置修改也会 version+1，必须不能抑制补跑。
func TestMisfireDBCronFingerprintVersusTaskVersion(t *testing.T) {
	const cronA = "0 * * * *"   // 每小时整点
	const cronB = "*/5 * * * *" // 每 5 分钟

	// 场景 A：只改非 Cron 配置（timeout）→ Cron 未变 → 必须照常补跑。
	t.Run("non_cron_change_keeps_catchup", func(t *testing.T) {
		h := newMisfireDBHarness(t, "")
		t2 := h.setupCronBaseline(t, cronA)
		misfireDBTouchNonCron(t)
		h.dropWatermarkAndRestart(t)

		// t2+60m 是 A 在停机窗口内真正错过的计划时刻。
		h.roundAt(t2.Add(65 * time.Minute))
		plans, _ := misfireAutoRoots(t)
		want := t2.Add(60 * time.Minute).UnixMilli()
		if len(plans) != 2 || plans[1] != want {
			t.Fatalf("non-cron config change wrongly suppressed catchup: roots = %v, want [%d %d]",
				plans, t2.UnixMilli(), want)
		}
	})

	// 场景 B：确实改 Cron → 不得用新表达式回算旧窗口。
	t.Run("cron_change_skips_catchup", func(t *testing.T) {
		h := newMisfireDBHarness(t, "")
		t2 := h.setupCronBaseline(t, cronA)
		h.switchCron(cronB, true)
		h.dropWatermarkAndRestart(t)

		h.roundAt(t2.Add(27 * time.Minute))
		plans, _ := misfireAutoRoots(t)
		if len(plans) != 1 || plans[0] != t2.UnixMilli() {
			t.Fatalf("cron change backfilled with new expression: roots = %v, want only %d",
				plans, t2.UnixMilli())
		}
		// 重基之后按 B 正常补跑，不能被永久阻塞。
		h.roundAt(t2.Add(41 * time.Minute))
		plans, _ = misfireAutoRoots(t)
		if len(plans) != 2 || plans[1] != t2.Add(40*time.Minute).UnixMilli() {
			t.Fatalf("after rebaseline roots = %v, want catchup at %d",
				plans, t2.Add(40*time.Minute).UnixMilli())
		}
	})

	// 场景 C：先改普通配置再改 Cron（version 连续 +2）→ 仍按最终 Cron 判定。
	t.Run("non_cron_then_cron_change", func(t *testing.T) {
		h := newMisfireDBHarness(t, "")
		t2 := h.setupCronBaseline(t, cronA)
		misfireDBTouchNonCron(t)
		h.switchCron(cronB, true)
		h.dropWatermarkAndRestart(t)

		h.roundAt(t2.Add(27 * time.Minute))
		plans, _ := misfireAutoRoots(t)
		if len(plans) != 1 || plans[0] != t2.UnixMilli() {
			t.Fatalf("multi-change task backfilled with new expression: roots = %v, want only %d",
				plans, t2.UnixMilli())
		}
		h.roundAt(t2.Add(41 * time.Minute))
		plans, _ = misfireAutoRoots(t)
		if len(plans) != 2 || plans[1] != t2.Add(40*time.Minute).UnixMilli() {
			t.Fatalf("multi-change task catchup after rebaseline = %v, want %d",
				plans, t2.Add(40*time.Minute).UnixMilli())
		}
	})

	// 历史 Root（无 Cron 指纹）必须保守 fail-closed：无法证明 Cron 未变则不补跑。
	t.Run("legacy_root_without_fingerprint_stays_conservative", func(t *testing.T) {
		h := newMisfireDBHarness(t, "")
		t2 := h.setupCronBaseline(t, cronA)
		misfireDBSetCronFingerprint(t, "")
		misfireDBTouchNonCron(t)
		h.dropWatermarkAndRestart(t)

		h.roundAt(t2.Add(65 * time.Minute))
		plans, _ := misfireAutoRoots(t)
		if len(plans) != 1 || plans[0] != t2.UnixMilli() {
			t.Fatalf("legacy root without fingerprint must be conservative: roots = %v, want only %d",
				plans, t2.UnixMilli())
		}
	})
}

// TestMisfireCronFingerprintColumnMigration 验证既有库升级路径：
// 缺少 cron_fingerprint 列时迁移必须幂等补列，历史行默认 ''（保守语义）。
func TestMisfireCronFingerprintColumnMigration(t *testing.T) {
	_ = newMisfireDBHarness(t, "") // 准备隔离的真实 MySQL 库与第五阶段表结构
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "ALTER TABLE crocodile_task_execution DROP COLUMN cron_fingerprint"); err != nil {
		t.Fatalf("drop cron_fingerprint: %v", err)
	}
	if err := execution.ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration after drop: %v", err)
	}
	var cnt int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crocodile_task_execution' AND COLUMN_NAME = 'cron_fingerprint'`).
		Scan(&cnt); err != nil {
		t.Fatalf("query column: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("cron_fingerprint column count = %d, want 1", cnt)
	}
	// 重复执行迁移必须幂等。
	if err := execution.ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("second ApplyPhase5Migration: %v", err)
	}
}
