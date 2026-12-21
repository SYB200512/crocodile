package schedule

import (
	"context"
	"database/sql"
	"errors"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-redis/redis"
	"github.com/gorhill/cronexpr"
	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	"go.uber.org/zap"
)

// Misfire（停机重启恢复）实现说明：
//
//   - 权威数据是 MySQL 执行台账 crocodile_task_execution：plan_time_ms 记录计划时刻，
//     uk_root_idempotency(idempotency_key) 保证 (task_id, plan_time_ms) 只能有一个 Root。
//   - Redis 水位只是「最近一次已处理计划时刻」的加速缓存，用于避免每轮对台账做
//     MAX(plan_time_ms) 扫描；水位缺失时回退到台账查询，Redis 丢失不影响正确性。
//   - 水位只在 Root 创建事务提交之后写入（见 recordAutoPlanWatermark），因此绝不会
//     出现「水位已推进但台账无 Root」的窗口；「Root 已提交但水位未写」的窗口由唯一
//     约束 + 幂等读取兜底，不会产生重复执行。
const (
	misfirePolicySkip        = "skip"
	misfirePolicyCatchupOnce = "catchup_once"

	defaultMisfireHorizon       = 24 * time.Hour
	defaultMisfireMaxPerRound   = 200
	defaultMisfireConcurrency   = 4
	defaultMisfireRatePerSecond = 20
	defaultMisfireStartupDelay  = 10 * time.Second

	// misfireScanInterval 补跑扫描周期（不作为配置项，避免配置面膨胀）。
	misfireScanInterval = 30 * time.Second
	// misfireScanBudgetFactor 单轮最多扫描的任务数 = 单轮补跑上限 * 该系数，
	// 保证扫描开销有界，游标保证剩余任务在后续轮次继续处理。
	misfireScanBudgetFactor = 5
	// misfireLedgerQueryFactor 单轮最多执行的台账兜底查询次数 = 单轮补跑上限 * 该系数。
	misfireLedgerQueryFactor = 1
	// misfireEnumLimit 单次「最后计划时刻」枚举的硬上限，仅用于防御异常表达式。
	misfireEnumLimit = 64
	// misfireMissedCountCap 审计用的 missed_count 上限，超过后标记为不精确。
	misfireMissedCountCap = 1000

	misfireWatermarkPrefix = "crocodile:misfire:watermark:"
	misfireWatermarkTTL    = 30 * 24 * time.Hour
)

// ---------- 配置读取（默认值与合法性由 startup.go 校验） ----------

func misfirePolicy() string {
	if config.CoreConf == nil {
		return misfirePolicySkip
	}
	p := strings.ToLower(strings.TrimSpace(config.CoreConf.Schedule.MisfirePolicy))
	if p == "" {
		return misfirePolicySkip
	}
	return p
}

func misfireCatchupEnabled() bool {
	return misfirePolicy() == misfirePolicyCatchupOnce
}

func misfireHorizon() time.Duration {
	if config.CoreConf == nil || config.CoreConf.Schedule.MisfireHorizon.Duration <= 0 {
		return defaultMisfireHorizon
	}
	return config.CoreConf.Schedule.MisfireHorizon.Duration
}

func misfireMaxPerRound() int {
	if config.CoreConf == nil || config.CoreConf.Schedule.MisfireCatchupMaxPerRound <= 0 {
		return defaultMisfireMaxPerRound
	}
	return config.CoreConf.Schedule.MisfireCatchupMaxPerRound
}

func misfireConcurrency() int {
	if config.CoreConf == nil || config.CoreConf.Schedule.MisfireCatchupConcurrency <= 0 {
		return defaultMisfireConcurrency
	}
	return config.CoreConf.Schedule.MisfireCatchupConcurrency
}

func misfireRatePerSecond() int {
	if config.CoreConf == nil || config.CoreConf.Schedule.MisfireCatchupRatePerSecond <= 0 {
		return defaultMisfireRatePerSecond
	}
	return config.CoreConf.Schedule.MisfireCatchupRatePerSecond
}

func misfireStartupDelay() time.Duration {
	if config.CoreConf == nil || config.CoreConf.Schedule.MisfireStartupDelay.Duration <= 0 {
		return defaultMisfireStartupDelay
	}
	return config.CoreConf.Schedule.MisfireStartupDelay.Duration
}

// misfireQueueCapacity 补跑任务队列容量：等于单轮补跑上限，保证「一轮的补跑量」
// 都能入队，队列满时由扫描器显式延后而不是丢弃。
func misfireQueueCapacity() int {
	n := misfireMaxPerRound()
	if n < misfireConcurrency() {
		n = misfireConcurrency()
	}
	if n > 4096 {
		n = 4096
	}
	return n
}

// ---------- Redis 水位（辅助缓存） ----------

// misfireWatermark 记录任务最近一次已处理的 auto 计划时刻，以及当时使用的
// Cron 表达式指纹：表达式变更后不能再用新表达式回算旧配置的停机窗口。
type misfireWatermark struct {
	PlanTimeMs int64
	CronHash   uint64
}

func misfireWatermarkKey(taskID string) string {
	return misfireWatermarkPrefix + taskID
}

func encodeMisfireWatermark(wm misfireWatermark) string {
	return strconv.FormatInt(wm.PlanTimeMs, 10) + ":" + strconv.FormatUint(wm.CronHash, 10)
}

func decodeMisfireWatermark(raw string) (misfireWatermark, bool) {
	parts := strings.SplitN(raw, ":", 2)
	if len(parts) != 2 {
		return misfireWatermark{}, false
	}
	plan, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || plan <= 0 {
		return misfireWatermark{}, false
	}
	hash, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		hash = 0
	}
	return misfireWatermark{PlanTimeMs: plan, CronHash: hash}, true
}

// cronExprHash 计算 Cron 表达式指纹，用于识别水位是否来自旧表达式。
func cronExprHash(expr string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.Join(strings.Fields(expr), " ")))
	return h.Sum64()
}

func (s *cacheSchedule2) getMisfireWatermark(taskID string) (misfireWatermark, bool) {
	if s == nil || s.redis == nil {
		return misfireWatermark{}, false
	}
	raw, err := s.redis.Get(misfireWatermarkKey(taskID)).Result()
	if err != nil {
		if err != redis.Nil {
			log.Debug("read misfire watermark failed", zap.String("taskid", taskID), zap.Error(err))
		}
		return misfireWatermark{}, false
	}
	return decodeMisfireWatermark(raw)
}

func (s *cacheSchedule2) setMisfireWatermark(taskID string, wm misfireWatermark) {
	if s == nil || s.redis == nil || wm.PlanTimeMs <= 0 {
		return
	}
	if err := s.redis.Set(misfireWatermarkKey(taskID), encodeMisfireWatermark(wm), misfireWatermarkTTL).Err(); err != nil {
		// 水位只是加速缓存：写失败只会退化为下一轮走台账查询，不影响幂等正确性。
		log.Debug("write misfire watermark failed", zap.String("taskid", taskID), zap.Error(err))
	}
}

// recordAutoPlanWatermark 在 auto Root 创建事务提交之后推进水位。
// 必须在台账提交之后调用：宁可水位落后（下一轮靠唯一约束去重），也绝不能领先。
func recordAutoPlanWatermark(taskID string, planTimeMs int64) {
	s := Cron2
	if s == nil || s.redis == nil || taskID == "" || planTimeMs <= 0 {
		return
	}
	var hash uint64
	if t, ok := s.gettask(taskID); ok && t != nil {
		t.RLock()
		hash = cronExprHash(t.cronexpr)
		t.RUnlock()
	}
	s.setMisfireWatermark(taskID, misfireWatermark{PlanTimeMs: planTimeMs, CronHash: hash})
}

// ---------- MySQL 台账（权威依据） ----------

// ledgerLastAutoPlan 描述台账中任务最近一次已处理的 auto 计划，以及当时的 Cron 指纹与任务定义版本。
type ledgerLastAutoPlan struct {
	// PlanTimeMs 最近一次已落库（Root 已提交）的计划时刻。
	PlanTimeMs int64
	// RootTaskVersion 该 Root 创建时冻结的任务定义版本（crocodile_task_execution.task_version）。
	RootTaskVersion int64
	// CurrentTaskVersion 任务当前的定义版本（crocodile_task.version）。
	CurrentTaskVersion int64
	// CronFingerprint 该 Root 创建时冻结的 Cron 指纹；'' 表示本次改造前的历史行。
	CronFingerprint string
}

// ChangedAfterPlan 表示「最后一次已处理计划之后，任务定义发生过变更」。
// 注意：task.version 对任意有效修改（超时/任务数据等）都会 +1，因此它不能
// 单独作为 Cron 变更依据，只在 Cron 指纹缺失（历史行）时作为保守兜底。
func (l ledgerLastAutoPlan) ChangedAfterPlan() bool {
	return l.RootTaskVersion != l.CurrentTaskVersion
}

// ledgerLastAutoPlanQuery 以台账为主、任务表为定义版本来源，一次查询取回基线。
// 仅在 Redis 水位缺失（或缺少 Cron 指纹）时调用，扫描器有每轮查询预算。
const ledgerLastAutoPlanQuery = `SELECT e.plan_time_ms, e.task_version, t.version, e.cron_fingerprint
	FROM crocodile_task_execution e
	JOIN crocodile_task t ON t.id = e.task_id
	WHERE e.task_id = ? AND e.trigger_type = ?
	ORDER BY e.plan_time_ms DESC
	LIMIT 1`

// ledgerLastAutoPlanOf 返回任务最近一次已处理的 auto 计划及任务定义版本、Cron 指纹。
// 任务已删除时视为无基线（不补跑）。
func ledgerLastAutoPlanOf(ctx context.Context, taskID string) (ledgerLastAutoPlan, bool, error) {
	conn, err := db.GetConn(ctx)
	if err != nil {
		return ledgerLastAutoPlan{}, false, err
	}
	var plan, rootVer, curVer int64
	var fingerprint string
	err = conn.QueryRowContext(ctx, ledgerLastAutoPlanQuery, taskID, string(execution.TriggerAuto)).
		Scan(&plan, &rootVer, &curVer, &fingerprint)
	if errors.Is(err, sql.ErrNoRows) {
		// 任务已删除或从未执行过：无基线，不补跑。
		return ledgerLastAutoPlan{}, false, nil
	}
	if err != nil {
		return ledgerLastAutoPlan{}, false, err
	}
	if plan <= 0 {
		return ledgerLastAutoPlan{}, false, nil
	}
	return ledgerLastAutoPlan{
		PlanTimeMs:         plan,
		RootTaskVersion:    rootVer,
		CurrentTaskVersion: curVer,
		CronFingerprint:    fingerprint,
	}, true, nil
}

// recordAutoRootCronFingerprint 在 auto Root 创建之后冻结其 Cron 指纹。
// 只填空值（幂等、不覆盖），供 Redis 全丢后的 Cron 变更判定使用。
// 写在创建事务之外：失败只会退化为历史行语义（保守跳过），不会产生错误补跑。
func recordAutoRootCronFingerprint(rootID, taskID string) {
	if rootID == "" || taskID == "" {
		return
	}
	s := Cron2
	if s == nil {
		return
	}
	var hash uint64
	if t, ok := s.gettask(taskID); ok && t != nil {
		t.RLock()
		hash = cronExprHash(t.cronexpr)
		t.RUnlock()
	}
	if hash == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := db.GetConn(ctx)
	if err != nil {
		log.Debug("record cron fingerprint: get conn failed", zap.String("taskid", taskID), zap.Error(err))
		return
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx,
		"UPDATE crocodile_task_execution SET cron_fingerprint = ? WHERE root_execution_id = ? AND cron_fingerprint = ''",
		strconv.FormatUint(hash, 10), rootID); err != nil {
		log.Debug("record cron fingerprint failed",
			zap.String("taskid", taskID), zap.String("root_execution_id", rootID), zap.Error(err))
	}
}

// parseCronFingerprint 解析台账中的指纹（十进制 uint64）。
func parseCronFingerprint(raw string) (uint64, bool) {
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || v == 0 {
		return 0, false
	}
	return v, true
}

// ---------- 错过时刻计算 ----------

// lastMissedPlan 返回 (now-horizon, now] 内最后一个已到达的 Cron 计划时刻。
//
// 计算方式为「存在性二分 + 有界枚举」：
//  1. 谓词 exists(w) 表示 (now-w, now] 内是否存在计划时刻，用一次 expr.Next 判断；
//  2. 对 w 在 [0, horizon] 上二分，找到最小的 w 使得窗口内存在计划时刻；
//  3. 该窗口宽度即「距最近一次计划时刻的秒数」，其中只含极少量候选，枚举取最后一个。
//
// 成本为 O(log2(horizon)+k) 次 Next 调用，与停机时长、Cron 频率无关；只要窗口内
// 确实存在计划时刻就一定返回真正的「最近时刻」，不会因为扫描上限提前返回错误值。
func lastMissedPlan(expr *cronexpr.Expression, now time.Time, horizon time.Duration) (time.Time, bool) {
	if expr == nil || horizon <= 0 {
		return time.Time{}, false
	}
	nowSec := now.Truncate(time.Second).Local()
	horizonSec := int64(horizon / time.Second)
	if horizonSec <= 0 {
		horizonSec = 1
	}
	exists := func(wSec int64) bool {
		c := expr.Next(nowSec.Add(-time.Duration(wSec) * time.Second))
		return !c.IsZero() && !c.After(nowSec)
	}
	if !exists(horizonSec) {
		return time.Time{}, false
	}
	low, high := int64(0), horizonSec
	for low < high {
		mid := low + (high-low)/2
		if exists(mid) {
			high = mid
		} else {
			low = mid + 1
		}
	}
	cur := nowSec.Add(-time.Duration(low) * time.Second)
	var last time.Time
	for i := 0; i < misfireEnumLimit; i++ {
		c := expr.Next(cur)
		if c.IsZero() || c.After(nowSec) {
			break
		}
		last = c
		cur = c
	}
	if last.IsZero() {
		return time.Time{}, false
	}
	return last, true
}

// countMissedPlans 统计 (baselineMs, last] 内的计划时刻数量，用于审计 missed_count。
// 返回 exact=false 表示数量超过 cap，调用方应标记为「至少 cap 次」。
func countMissedPlans(expr *cronexpr.Expression, baselineMs int64, last time.Time, cap int) (int, bool) {
	if expr == nil || baselineMs <= 0 || cap <= 0 {
		return 0, false
	}
	cur := time.UnixMilli(baselineMs)
	n := 0
	for {
		c := expr.Next(cur)
		if c.IsZero() || c.After(last) {
			break
		}
		n++
		if n >= cap {
			return n, false
		}
		cur = c
	}
	return n, true
}

// ---------- 补跑引擎 ----------

type misfireJob struct {
	taskID     string
	planMs     int64
	cronHash   uint64
	missed     int
	missedAll  bool
	baselineMs int64
}

type misfireEngine struct {
	s      *cacheSchedule2
	jobs   chan misfireJob
	stopCh chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
	limit  *time.Ticker

	mu      sync.Mutex
	cursor  string
	stopped bool
	wg      sync.WaitGroup

	ledgerBudget int64
}

// startMisfireRecovery 启动补跑扫描协程与固定数量的补跑 Worker。
// 固定 Worker 数 + 有界队列，不随任务数量增长。
func (s *cacheSchedule2) startMisfireRecovery() {
	if s == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	rate := misfireRatePerSecond()
	interval := time.Second / time.Duration(rate)
	if interval <= 0 {
		interval = time.Second
	}
	eng := &misfireEngine{
		s:      s,
		jobs:   make(chan misfireJob, misfireQueueCapacity()),
		stopCh: make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
		limit:  time.NewTicker(interval),
	}
	s.mf = eng

	eng.wg.Add(1)
	go eng.run()

	workers := misfireConcurrency()
	for i := 0; i < workers; i++ {
		eng.wg.Add(1)
		go eng.worker()
	}
	log.Info("misfire recovery started",
		zap.String("policy", misfirePolicy()),
		zap.Int("workers", workers),
		zap.Int("maxperround", misfireMaxPerRound()),
		zap.Int("ratepersecond", rate),
		zap.Duration("startupdelay", misfireStartupDelay()),
		zap.Duration("horizon", misfireHorizon()))
}

// stopMisfireRecovery 停止扫描与 Worker 并等待退出（可重复调用）。
func (s *cacheSchedule2) stopMisfireRecovery() {
	eng := s.mf
	if eng == nil {
		return
	}
	eng.mu.Lock()
	if eng.stopped {
		eng.mu.Unlock()
		eng.wg.Wait()
		return
	}
	eng.stopped = true
	eng.mu.Unlock()

	close(eng.stopCh)
	eng.cancel()
	eng.limit.Stop()
	eng.wg.Wait()
}

func (m *misfireEngine) stopping() bool {
	select {
	case <-m.stopCh:
		return true
	default:
		return false
	}
}

func (m *misfireEngine) run() {
	defer m.wg.Done()
	if m.stopping() {
		return
	}
	// 启动延迟：避开启动瞬间与整分/整点 cron 洪峰叠加。
	delay := misfireStartupDelay()
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-m.stopCh:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
	for {
		m.scanRoundAt(time.Now())
		// skip 策略只做一次启动审计扫描（记录检测结果），不持续占用资源。
		if !misfireCatchupEnabled() {
			return
		}
		select {
		case <-m.stopCh:
			return
		case <-time.After(misfireScanInterval):
		}
	}
}

// scanRoundAt 执行一轮扫描：按游标遍历本机负责的任务，识别错过时刻并投递补跑任务。
// now 显式传入以便测试构造确定性的停机窗口。
func (m *misfireEngine) scanRoundAt(now time.Time) {
	if m.stopping() {
		return
	}
	if !misfireIngressAllowed() {
		return
	}
	ids := m.s.snapshotTaskIDs()
	if len(ids) == 0 {
		return
	}
	m.ledgerBudget = int64(misfireMaxPerRound() * misfireLedgerQueryFactor)

	budget := misfireMaxPerRound()
	scanBudget := budget * misfireScanBudgetFactor
	dispatched, scanned := 0, 0
	start := m.cursorIndex(ids)

	for i := 0; i < len(ids) && scanned < scanBudget; i++ {
		if m.stopping() {
			return
		}
		id := ids[(start+i)%len(ids)]
		scanned++
		m.setCursor(id)

		// 分片所有权：每个任务都重新检查，失权立即停止本轮，剩余任务交给新属主。
		if !m.s.isOwnedShard(id) {
			metrics.MisfireSkipped.WithLabelValues("ownership_lost").Inc()
			log.Warn("misfire scan stopped: shard ownership lost", zap.String("taskid", id))
			return
		}
		t, ok := m.s.gettask(id)
		if !ok {
			continue
		}
		job, reason := m.evaluate(t, now)
		if job == nil {
			if reason != "" {
				metrics.MisfireSkipped.WithLabelValues(reason).Inc()
				if reason == "ledger_budget" || reason == "ledger_error" {
					// 台账查询预算耗尽或台账不可用：停止本轮，剩余任务下一轮继续。
					return
				}
			}
			continue
		}
		if !misfireCatchupEnabled() {
			metrics.MisfireSkipped.WithLabelValues("policy_skip").Inc()
			continue
		}
		if dispatched >= budget {
			// 预算耗尽：剩余任务保持待处理，游标已停在此处，下一轮继续。
			metrics.MisfireDeferred.WithLabelValues("budget").Inc()
			return
		}
		if !m.dispatch(*job) {
			metrics.MisfireDeferred.WithLabelValues("queue_full").Inc()
			return
		}
		dispatched++
	}
}

// evaluate 判断单个任务是否存在需要补跑的计划时刻。
// 返回 (nil, reason) 表示不补跑及原因；reason 为空表示没有错过时刻。
func (m *misfireEngine) evaluate(t *task2, now time.Time) (*misfireJob, string) {
	t.RLock()
	canrun := t.canrun
	expr := t.expr
	exprStr := t.cronexpr
	t.RUnlock()
	if !canrun {
		return nil, "task_stopped"
	}
	if expr == nil {
		return nil, "invalid_expr"
	}
	curHash := cronExprHash(exprStr)

	ctx, cancel := context.WithTimeout(m.ctx, 3*time.Second)
	defer cancel()

	var baseline int64
	wm, ok := m.s.getMisfireWatermark(t.id)
	if ok && wm.PlanTimeMs > 0 && wm.CronHash != 0 {
		if wm.CronHash != curHash {
			// Cron 已变更：旧水位与当前表达式不匹配，不能用新表达式回算旧窗口。
			// 直接把基线推进到当前时刻，避免重复报告与错误补跑。
			m.s.setMisfireWatermark(t.id, misfireWatermark{PlanTimeMs: now.UnixMilli(), CronHash: curHash})
			return nil, "cron_changed"
		}
		baseline = wm.PlanTimeMs
	} else {
		// Redis 水位缺失或缺少 Cron 指纹（例如缓存丢失）：以 MySQL 台账为权威依据
		// 恢复基线，并用台账冻结的 Cron 指纹判断表达式是否变更。
		if atomic.LoadInt64(&m.ledgerBudget) <= 0 {
			return nil, "ledger_budget"
		}
		atomic.AddInt64(&m.ledgerBudget, -1)
		last, found, err := ledgerLastAutoPlanOf(ctx, t.id)
		if err != nil {
			log.Warn("query execution ledger for misfire baseline failed",
				zap.String("taskid", t.id), zap.Error(err))
			return nil, "ledger_error"
		}
		if !found {
			// 无历史：新任务（或从未执行过），不得把创建之前的时间当作错过。
			return nil, "no_baseline"
		}
		if rootHash, ok := parseCronFingerprint(last.CronFingerprint); ok {
			// 有冻结指纹：只有 Cron 表达式变化才重基；普通配置修改（超时/任务数据等
			// 引起的 version+1）不影响计划时刻语义，必须照常补跑。
			if rootHash != curHash {
				log.Info("misfire catchup skipped: cron expression changed after the last processed plan",
					zap.String("taskid", t.id),
					zap.Int64("baseline_plan_ms", last.PlanTimeMs),
					zap.String("root_cron_fingerprint", last.CronFingerprint),
					zap.Uint64("current_cron_fingerprint", curHash))
				m.s.setMisfireWatermark(t.id, misfireWatermark{PlanTimeMs: now.UnixMilli(), CronHash: curHash})
				return nil, "cron_changed"
			}
		} else if last.ChangedAfterPlan() {
			// Cron 指纹缺失（本次改造前的历史行）时只能用定义版本保守兜底：
			// 无法证明 Cron 未变，就不补跑，避免用新表达式回算旧窗口。
			log.Info("misfire catchup skipped: cron fingerprint unknown and task definition changed",
				zap.String("taskid", t.id),
				zap.Int64("root_task_version", last.RootTaskVersion),
				zap.Int64("current_task_version", last.CurrentTaskVersion),
				zap.Int64("baseline_plan_ms", last.PlanTimeMs))
			m.s.setMisfireWatermark(t.id, misfireWatermark{PlanTimeMs: now.UnixMilli(), CronHash: curHash})
			return nil, "cron_changed"
		}
		baseline = last.PlanTimeMs
		m.s.setMisfireWatermark(t.id, misfireWatermark{PlanTimeMs: last.PlanTimeMs, CronHash: curHash})
	}

	lastMissed, found := lastMissedPlan(expr, now, misfireHorizon())
	if !found || lastMissed.UnixMilli() <= baseline {
		return nil, ""
	}
	missed, exact := countMissedPlans(expr, baseline, lastMissed, misfireMissedCountCap)

	metrics.MisfireDetected.WithLabelValues(misfirePolicy()).Inc()
	metrics.MisfireDelay.Observe(now.Sub(lastMissed).Seconds())

	return &misfireJob{
		taskID:     t.id,
		planMs:     lastMissed.UnixMilli(),
		cronHash:   curHash,
		missed:     missed,
		missedAll:  exact,
		baselineMs: baseline,
	}, ""
}

// dispatch 非阻塞投递补跑任务；队列满返回 false（调用方延后处理，不丢弃）。
func (m *misfireEngine) dispatch(job misfireJob) bool {
	select {
	case <-m.stopCh:
		return false
	case m.jobs <- job:
		metrics.MisfireQueueDepth.Inc()
		return true
	default:
		return false
	}
}

func (m *misfireEngine) worker() {
	defer m.wg.Done()
	for {
		select {
		case <-m.stopCh:
			return
		case job := <-m.jobs:
			metrics.MisfireQueueDepth.Dec()
			m.runJob(job)
		}
	}
}

// runJob 执行一次补跑。速率由全局 Ticker 控制，所有权在派发前再次确认。
func (m *misfireEngine) runJob(job misfireJob) {
	select {
	case <-m.stopCh:
		return
	case <-m.limit.C:
	}
	if m.stopping() {
		return
	}
	// 扫描到执行之间可能已失权：这里再确认一次，避免旧 Master 继续制造无效补跑。
	if !m.s.isOwnedShard(job.taskID) {
		metrics.MisfireSkipped.WithLabelValues("ownership_lost").Inc()
		return
	}
	ctx, cancel := context.WithTimeout(m.ctx, 10*time.Minute)
	defer cancel()

	start := time.Now()
	root, err := m.s.runMisfireCatchup(ctx, job.taskID, job.planMs)
	elapsed := time.Since(start)

	fields := []zap.Field{
		zap.String("taskid", job.taskID),
		zap.String("policy", misfirePolicy()),
		zap.Int64("baseline_plan_ms", job.baselineMs),
		zap.Int64("last_missed_plan_ms", job.planMs),
		zap.Int("missed_count", job.missed),
		zap.Bool("missed_count_exact", job.missedAll),
		zap.Duration("elapsed", elapsed),
	}
	if root != nil {
		fields = append(fields, zap.String("root_execution_id", root.RootExecutionID), zap.String("root_status", string(root.Status)))
	}
	if err != nil {
		reason := misfireErrorReason(err)
		metrics.MisfireSkipped.WithLabelValues(reason).Inc()
		if reason == "internal" {
			metrics.MisfireCatchup.WithLabelValues("error").Inc()
		}
		fields = append(fields, zap.String("result", "not_executed"), zap.String("reason", reason), zap.Error(err))
		log.Warn("misfire catchup not executed", fields...)
		return
	}
	result := "success"
	if root != nil {
		switch root.Status {
		case execution.RootSkipped:
			result = "skipped"
		case execution.RootFailed:
			result = "failed"
		case execution.RootCanceled:
			result = "canceled"
		}
	}
	metrics.MisfireCatchup.WithLabelValues(result).Inc()
	fields = append(fields, zap.String("result", result))
	log.Info("misfire catchup executed", fields...)
}

// runMisfireCatchup 复用现有 RunAutoRoot 入口：分片所有权、入口暂停、旧路径开关、
// Root 创建事务、幂等唯一约束、Fencing、状态机与恢复扫描全部沿用，不另建执行入口。
func (s *cacheSchedule2) runMisfireCatchup(ctx context.Context, taskID string, planTimeMs int64) (*execution.RootExecution, error) {
	if s.misfireRunFunc != nil {
		return s.misfireRunFunc(ctx, taskID, planTimeMs)
	}
	return s.newMasterExecutor().RunAutoRoot(ctx, taskID, planTimeMs)
}

// misfireErrorReason 将补跑错误归类为有限原因标签，避免把错误文本写入标签。
func misfireErrorReason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, execution.ErrStaleFencingToken):
		return "ownership_lost"
	case errors.Is(err, execution.ErrExecutionIngressPaused):
		return "ingress_paused"
	case errors.Is(err, execution.ErrLegacyExecutionPathActive):
		return "legacy_path"
	default:
		return "internal"
	}
}

// misfireIngressAllowed 判定当前配置是否允许补跑：
//   - LegacyExecutionPath=true：旧路径没有可靠的 plan_time 语义，禁用补跑，避免
//     因创建 Root 而把任务永久切到新执行路径；
//   - DisableNewExecution=true：遵守新执行入口暂停闸门，不绕过。
func misfireIngressAllowed() bool {
	if config.CoreConf == nil {
		return true
	}
	sched := config.CoreConf.Schedule
	if sched.LegacyExecutionPath {
		metrics.MisfireSkipped.WithLabelValues("legacy_path").Inc()
		log.Warn("misfire catchup disabled: legacy execution path is active")
		return false
	}
	if sched.DisableNewExecution {
		metrics.MisfireSkipped.WithLabelValues("ingress_paused").Inc()
		log.Warn("misfire catchup disabled: new execution ingress is paused")
		return false
	}
	return true
}

// ---------- 任务快照与游标 ----------

// snapshotTaskIDs 返回当前本机缓存的全部任务 ID（升序），用于按游标分批扫描。
func (s *cacheSchedule2) snapshotTaskIDs() []string {
	s.RLock()
	ids := make([]string, 0, len(s.ts))
	for id := range s.ts {
		ids = append(ids, id)
	}
	s.RUnlock()
	sort.Strings(ids)
	return ids
}

func (m *misfireEngine) cursorIndex(ids []string) int {
	m.mu.Lock()
	cursor := m.cursor
	m.mu.Unlock()
	if cursor == "" || len(ids) == 0 {
		return 0
	}
	i := sort.SearchStrings(ids, cursor)
	if i >= len(ids) {
		return 0
	}
	return i
}

func (m *misfireEngine) setCursor(id string) {
	m.mu.Lock()
	m.cursor = id
	m.mu.Unlock()
}
