package schedule

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	"github.com/labulaka521/crocodile/core/schedule/cluster"
	"github.com/labulaka521/crocodile/core/schedule/shard"
	"github.com/labulaka521/crocodile/core/schedule/wheel"
	"github.com/labulaka521/crocodile/core/utils/define"
	"go.uber.org/zap"
)

type shardState int

const (
	shardUnowned shardState = iota
	shardCampaigning
	shardActivating
	shardLoading
	shardOwned
	shardReleasing
)

type ownEventKind int

const (
	evStart ownEventKind = iota
	evShutdown
	evMembers
	evCampaignResult
	evFenceResult
	evLeaderLost
	evSessionLost
	evReconnected
	evLoadResult
	evLoadRetry
	evQueryResult
	evPubSub
	evFire
	evResync
	evResignDone
	evInspect
)

// ownInspect 是测试/诊断用的状态快照，通过事件循环串行获取，避免数据竞争。
type ownInspect struct {
	shardID         int
	state           shardState
	epoch           uint64
	leadership      bool
	desired         bool
	pending         int
	campaignAttempt uint64
	loadAttempt     uint64
	stage           loadStage
	retryBackoff    time.Duration
	overflowCount   int
	owned           bool
	fenceToken      uint64
	activeCampaign  int
	activeMonitor   int
	activeResign    int
	activeFence     int
	sessionGen      uint64
	paused          bool
	closing         bool
}

type loadStage int

const (
	stageNone loadStage = iota
	stageReplay
)

type shardLocalState struct {
	shardID int
	state   shardState
	epoch   uint64

	campaignAttempt uint64
	loadAttempt     uint64
	leadership      bool
	desired         bool
	eventSeq        uint64
	taskSeq         map[string]uint64

	tasks         map[string]struct{}
	pending       []EventData
	snapshotTasks map[string]define.GetTask
	stage         loadStage

	campaignCancel context.CancelFunc
	monitorCancel  context.CancelFunc
	fenceCancel    context.CancelFunc
	fenceToken     uint64
	activatedAt    time.Time
	election       cluster.ShardElection

	retryTimer   *time.Timer
	retryBackoff time.Duration
	retryToken   uint64

	overflowCount int
}

type loadRequest struct {
	shardID     int
	loadAttempt uint64
	sessionGen  uint64
	epoch       uint64
	sharder     *shard.Sharder
}

type loadKey struct {
	shardID     int
	loadAttempt uint64
}

type loadResult struct {
	requests   []loadRequest
	grouped    map[loadKey][]define.GetTask
	sessionGen uint64
	err        error
}

type queryKind int

const (
	queryTask queryKind = iota
	queryReplay
)

type queryRequest struct {
	kind          queryKind
	sessionGen    uint64
	shardID       int
	epoch         uint64
	loadAttempt   uint64
	taskID        string
	seq           uint64
	events        []EventData
	snapshotTasks map[string]define.GetTask
}

type queryResult struct {
	req        queryRequest
	task       *define.GetTask
	notFound   bool
	err        error
	finalTasks map[string]define.GetTask
	runOps     []EventData
}

// ownEvent 是 ownership 管理器的事件类型，包含所有可能的事件类型。
type ownEvent struct {
	kind            ownEventKind           //事件类型
	sessionGen      uint64                 //会话代次
	shardID         int                    //分片ID
	campaignAttempt uint64                 //竞选尝试次数
	loadAttempt     uint64                 //加载尝试次数
	epoch           uint64                 //epoch版本
	election        cluster.ShardElection  //分片选举器
	err             error                  //错误信息
	snap            cluster.MemberSnapshot //成员快照
	reset           bool                   //是否重置
	coord           cluster.Coordinator    //协调器
	req             queryRequest           //查询请求
	res             *queryResult           //查询结果
	batch           *loadResult            //加载结果批次
	data            EventData              //事件数据
	fire            wheel.FireEvent        //事件触发器
	retryToken      uint64                 //重试令牌
	fenceToken      uint64                 //fence令牌
	inspectCh       chan ownInspect
}

type ownConfig struct {
	nodeID        string
	instanceID    string
	shardCount    int
	nodeVirtuals  int
	coordFactory  func() (cluster.Coordinator, error)
	source        taskSource
	pendingLimit  int
	loadTimeout   time.Duration
	queryTimeout  time.Duration
	resignTimeout time.Duration
	fenceRepo     execution.ShardFenceRepository
}

type ownershipManager struct {
	s   *cacheSchedule2 //任务调度器
	cfg ownConfig       //ownership配置参数

	events    chan ownEvent //事件通道
	stopCh    chan struct{} //停止通道
	done      chan struct{} //完成通道
	loopDone  chan struct{} //循环完成通道
	closeOnce sync.Once     //关闭通道

	loadReqCh    chan loadRequest   //加载请求通道
	queryReqCh   chan queryRequest  //查询请求通道
	loaderCtx    context.Context    //加载上下文
	loaderCancel context.CancelFunc //加载取消文
	loaderDone   chan struct{}      //加载完成通道
	queryCtx     context.Context    //查询上下文
	queryCancel  context.CancelFunc //查询取消文
	queryDone    chan struct{}      //查询完成通道

	mu          sync.RWMutex   //读写锁，用于保护共享状态
	ownedMap    map[int]bool   //已拥有分片映射
	epochMap    map[int]uint64 //分片epoch映射
	pausedFlag  bool           //暂停标志
	closingFlag bool           //关闭标志
	sharderRef  *shard.Sharder //分片器引用

	// loop 独占状态
	started        bool                     //是否已启动
	closing        bool                     //是否正在关闭
	paused         bool                     //是否已暂停
	reconnecting   bool                     //是否正在重新连接
	coord          cluster.Coordinator      //协调器
	sessionGen     uint64                   //会话生成器
	sharder        *shard.Sharder           //分片器引用
	shards         map[int]*shardLocalState //分片本地状态映射
	activeCampaign int                      //当前活动的竞选尝试次数
	activeMonitor  int                      //当前活动的监控尝试次数
	activeResign   int                      //当前活动的 resign 尝试次数
	activeFence    int                      //当前活动的 fence 尝试次数
	watchCancel    context.CancelFunc       //监控取消文
	initCoord      cluster.Coordinator      //初始化协调器
	initSnap       cluster.MemberSnapshot   //初始化成员快照
}

func newOwnershipManager(s *cacheSchedule2, cfg ownConfig, coord cluster.Coordinator, snap cluster.MemberSnapshot) *ownershipManager {
	if cfg.pendingLimit <= 0 {
		cfg.pendingLimit = 256
	}
	if cfg.loadTimeout <= 0 {
		cfg.loadTimeout = 10 * time.Second
	}
	if cfg.queryTimeout <= 0 {
		cfg.queryTimeout = 5 * time.Second
	}
	if cfg.resignTimeout <= 0 {
		cfg.resignTimeout = 2 * time.Second
	}
	if cfg.source == nil {
		cfg.source = defaultTaskSource{}
	}
	if cfg.fenceRepo == nil {
		// Missing fence persistence must fail closed: never mark a shard Owned
		// without a successful MySQL primary activation.
		cfg.fenceRepo = failClosedFenceRepo{}
	}
	//创建所有权管理器，用于管理分片的所有权状态和相关操作
	m := &ownershipManager{
		s:          s,                              //任务调度器
		cfg:        cfg,                            //ownership配置参数
		events:     make(chan ownEvent, 1024),      //事件通道
		stopCh:     make(chan struct{}),            //停止通道
		done:       make(chan struct{}),            //完成通道
		loopDone:   make(chan struct{}),            //循环完成通道
		ownedMap:   make(map[int]bool),             //已拥有分片映射
		epochMap:   make(map[int]uint64),           //分片epoch映射
		shards:     make(map[int]*shardLocalState), //分片本地状态映射
		loadReqCh:  make(chan loadRequest, 1024),   //加载请求通道
		queryReqCh: make(chan queryRequest, 2048),  //查询请求通道
		initCoord:  coord,                          //初始化协调器
		initSnap:   snap,                           //初始化成员快照
	}
	return m
}

// Start 启动所有权管理器
func (m *ownershipManager) Start() {
	m.loaderCtx, m.loaderCancel = context.WithCancel(context.Background())
	m.queryCtx, m.queryCancel = context.WithCancel(context.Background())
	m.loaderDone = make(chan struct{}) //创建一个加载完整通道，当所有分片加载完成后，发送一个空结构体到该通道
	m.queryDone = make(chan struct{})  //创建一个查询完成通道，当所有查询完成后，发送一个空结构体到该通道
	//开启协程，用于处理加载请求和查询请求
	go m.loaderLoop()
	//开启协程，用于处理查询请求
	go m.queryLoop()
	//开启协程，用于处理事件循环
	go m.loop()
}

// post 发送事件到事件通道
func (m *ownershipManager) post(ev ownEvent) {
	select {
	case m.events <- ev:
	case <-m.done:
	}
}

func (m *ownershipManager) postFire(ev wheel.FireEvent) {
	m.post(ownEvent{kind: evFire, fire: ev})
}

func (m *ownershipManager) postPubSub(data EventData) {
	m.post(ownEvent{kind: evPubSub, data: data})
}

func (m *ownershipManager) member() cluster.Member {
	return cluster.Member{NodeID: m.cfg.nodeID, InstanceID: m.cfg.instanceID}
}

func (m *ownershipManager) pendingLimit() int {
	if m.cfg.pendingLimit <= 0 {
		return 256
	}
	return m.cfg.pendingLimit
}

// loop协程，用于处理事件循环，包括初始化、成员更新、竞选、监控、重新连接、加载、查询、发布、事件处理
func (m *ownershipManager) loop() {
	//defer 关闭循环完成通道和完成通道
	defer close(m.loopDone)
	defer close(m.done)
	//循环事件处理通道
	for _, ev := range []ownEvent{{kind: evStart}} {
		//调用handleEvent处理初始化事件，初始化协调器和会话生成器
		m.handleEvent(ev)
	}
	for {
		select {
		case ev := <-m.events:
			m.handleEvent(ev)
			//检查是否完成关闭操作（所有分片加载完成、所有查询完成、所有竞选完成、所有监控完成、所有重新连接完成、所有加载完成、所有查询完成、所有发布完成）
			if m.checkClosingDoneLocked() {
				return
			}
		case <-m.stopCh:
			return
		}
	}
}

// handleEvent处理事件，包括初始化、成员更新、竞选、监控、重新连接、加载、查询、发布、事件处理
func (m *ownershipManager) handleEvent(ev ownEvent) {
	switch ev.kind {
	case evStart:
		//如果初始化协调器为空，直接返回
		if m.initCoord == nil {
			return
		}
		m.coord = m.initCoord
		//第一代会话
		m.sessionGen = 1
		//表示当前所有权管理器已启动，开始监听事件
		m.started = true
		//监控成员变化
		m.startWatchLocked(m.coord, m.initSnap, m.sessionGen)
		//监听租约丢失
		m.startSessionWatchLocked(m.coord, m.sessionGen)
		//按照初始快照算分片归属、触发竞选
		m.applyMembersLocked(m.initSnap)
	case evShutdown:
		m.beginClosingLocked()
	case evMembers:
		if m.closing || !m.started || ev.sessionGen != m.sessionGen || m.paused {
			return
		}
		m.applyMembersLocked(ev.snap)
	case evCampaignResult:
		m.handleCampaignResultLocked(ev)
	case evFenceResult:
		m.handleFenceResultLocked(ev)
	case evLeaderLost:
		m.handleLeaderLostLocked(ev)
	case evSessionLost:
		m.handleSessionLostLocked(ev)
	case evReconnected:
		m.handleReconnectedLocked(ev)
	case evLoadResult:
		m.handleLoadResultLocked(ev)
	case evLoadRetry:
		m.handleLoadRetryLocked(ev)
	case evQueryResult:
		m.handleQueryResultLocked(ev)
	case evPubSub:
		m.handlePubSubLocked(ev.data)
	case evFire:
		if m.closing || m.paused {
			return
		}
		m.s.handleFire(ev.fire)
	case evResync:
		if m.closing || m.paused {
			return
		}
		m.reconcileLocked()
	case evResignDone:
		if m.activeResign > 0 {
			m.activeResign--
		}
		if ev.err != nil {
			log.Warn("resign leadership failed", zap.Error(ev.err))
		}
	case evInspect:
		if ev.inspectCh == nil {
			return
		}
		res := ownInspect{
			shardID:        ev.shardID,
			activeCampaign: m.activeCampaign,
			activeMonitor:  m.activeMonitor,
			activeResign:   m.activeResign,
			activeFence:    m.activeFence,
			sessionGen:     m.sessionGen,
			paused:         m.paused,
			closing:        m.closing,
		}
		if st := m.shards[ev.shardID]; st != nil {
			res.state = st.state
			res.epoch = st.epoch
			res.leadership = st.leadership
			res.desired = st.desired
			res.pending = len(st.pending)
			res.campaignAttempt = st.campaignAttempt
			res.loadAttempt = st.loadAttempt
			res.stage = st.stage
			res.retryBackoff = st.retryBackoff
			res.overflowCount = st.overflowCount
			res.fenceToken = st.fenceToken
		}
		m.mu.RLock()
		res.owned = m.ownedMap[ev.shardID]
		m.mu.RUnlock()
		ev.inspectCh <- res
	}
}

// inspect 通过事件循环串行获取指定 Shard 的本地状态（用于测试/诊断）。
func (m *ownershipManager) inspect(shardID int) ownInspect {
	ch := make(chan ownInspect, 1)
	select {
	case m.events <- ownEvent{kind: evInspect, shardID: shardID, inspectCh: ch}:
	case <-m.done:
		return ownInspect{}
	}
	select {
	case v := <-ch:
		return v
	case <-m.done:
		return ownInspect{}
	}
}

// ---------- 对外快照访问（线程安全） ----------

func (m *ownershipManager) isOwnedShard(taskID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closingFlag || m.pausedFlag {
		return false
	}
	sh := m.sharderRef
	if sh == nil {
		return false
	}
	return m.ownedMap[sh.ShardOf(taskID)]
}

func (m *ownershipManager) currentEpochForTask(taskID string) uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sh := m.sharderRef
	if sh == nil {
		return 0
	}
	return m.epochMap[sh.ShardOf(taskID)]
}

func (m *ownershipManager) fireValid(ev wheel.FireEvent) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closingFlag || m.pausedFlag {
		return false
	}
	sh := m.sharderRef
	if sh == nil {
		return false
	}
	sid := sh.ShardOf(ev.ID)
	if !m.ownedMap[sid] {
		return false
	}
	return m.epochMap[sid] == ev.Epoch
}

func (m *ownershipManager) shardOfTask(taskID string) (int, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sh := m.sharderRef
	if sh == nil {
		return 0, false
	}
	return sh.ShardOf(taskID), true
}

func (m *ownershipManager) setOwned(shardID int, v bool) {
	m.mu.Lock()
	if v {
		m.ownedMap[shardID] = true
	} else {
		delete(m.ownedMap, shardID)
	}
	owned := len(m.ownedMap)
	m.mu.Unlock()
	metrics.ShardOwned.Set(float64(owned))
}

func (m *ownershipManager) setEpoch(shardID int, epoch uint64) {
	m.mu.Lock()
	m.epochMap[shardID] = epoch
	m.mu.Unlock()
}

func (m *ownershipManager) setPaused(p bool) {
	m.mu.Lock()
	m.pausedFlag = p
	m.mu.Unlock()
}

func (m *ownershipManager) setClosing() {
	m.mu.Lock()
	m.closingFlag = true
	m.mu.Unlock()
}

func (m *ownershipManager) setSharder(sh *shard.Sharder) {
	m.mu.Lock()
	m.sharderRef = sh
	m.mu.Unlock()
}

// currentSharderSnapshot 返回只读环引用（用于 loader 分组）。
func (m *ownershipManager) currentSharderSnapshot() *shard.Sharder {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sharderRef
}

func (m *ownershipManager) ensureShardLocked(shardID int) *shardLocalState {
	st, ok := m.shards[shardID]
	if !ok {
		st = &shardLocalState{
			shardID: shardID,
			state:   shardUnowned,
			tasks:   make(map[string]struct{}),
			taskSeq: make(map[string]uint64),
		}
		m.shards[shardID] = st
	}
	return st
}

func (m *ownershipManager) releaseShardLocked(shardID int) cluster.ShardElection {
	st := m.shards[shardID]
	if st == nil {
		return nil
	}
	if st.state == shardOwned || st.state == shardLoading || st.state == shardActivating {
		st.epoch++
		m.setEpoch(shardID, st.epoch)
		m.clearShardTasksLocked(st)
	}
	if st.campaignCancel != nil {
		st.campaignCancel()
		st.campaignCancel = nil
	}
	if st.monitorCancel != nil {
		st.monitorCancel()
		st.monitorCancel = nil
	}
	if st.fenceCancel != nil {
		st.fenceCancel()
		st.fenceCancel = nil
	}
	st.fenceToken = 0
	if st.retryTimer != nil {
		st.retryTimer.Stop()
		st.retryTimer = nil
	}
	st.retryToken++
	st.pending = nil
	st.snapshotTasks = nil
	st.stage = stageNone
	st.leadership = false
	st.state = shardUnowned
	m.setOwned(shardID, false)
	el := st.election
	st.election = nil
	return el
}

func (m *ownershipManager) clearShardTasksLocked(st *shardLocalState) {
	for id := range st.tasks {
		m.s.deletetask(id)
	}
	st.tasks = make(map[string]struct{})
	m.setOwned(st.shardID, false)
}

func (m *ownershipManager) applyTaskLocked(st *shardLocalState, t *define.GetTask) {
	if t == nil {
		return
	}
	st.tasks[t.ID] = struct{}{}
	m.s.addtask(t.ID, t.Name, t.Cronexpr, GetRoutePolicy(t.HostGroupID, t.RoutePolicy), t.Run)
}

func (m *ownershipManager) startResign(election cluster.ShardElection) {
	if election == nil {
		return
	}
	m.activeResign++
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), m.cfg.resignTimeout)
		err := election.Resign(ctx)
		cancel()
		m.post(ownEvent{kind: evResignDone, err: err})
	}()
}

// shutdown 供 cacheSchedule2.Shutdown 调用：阻塞直到 Closing 状态机完成。
func (m *ownershipManager) shutdown() {
	m.closeOnce.Do(func() {
		m.setClosing()
		m.post(ownEvent{kind: evShutdown})
		<-m.loopDone
		// 停止 loader / query worker，确保迟到结果不会再生效
		m.loaderCancel()
		m.queryCancel()
		<-m.loaderDone
		<-m.queryDone
		// 注销成员并关闭 Session/Client
		if m.coord != nil {
			ctx, cancel := context.WithTimeout(context.Background(), m.cfg.resignTimeout)
			_ = m.coord.Unregister(ctx, m.member())
			cancel()
			_ = m.coord.Close()
		}
		close(m.stopCh)
	})
}

func (m *ownershipManager) beginClosingLocked() {
	if m.closing {
		return
	}
	m.closing = true
	if m.watchCancel != nil {
		m.watchCancel()
		m.watchCancel = nil
	}
	if m.loaderCancel != nil {
		m.loaderCancel()
	}
	if m.queryCancel != nil {
		m.queryCancel()
	}
	for _, st := range m.shards {
		wasLeader := st.leadership || st.state == shardLoading || st.state == shardOwned
		st.campaignAttempt++
		st.loadAttempt++
		el := m.releaseShardLocked(st.shardID)
		if wasLeader && el != nil {
			m.startResign(el)
		}
	}
}

func (m *ownershipManager) checkClosingDoneLocked() bool {
	if !m.closing {
		return false
	}
	if m.activeCampaign > 0 || m.activeMonitor > 0 || m.activeResign > 0 || m.activeFence > 0 {
		return false
	}
	return true
}

// sortedNodeIDs 对成员快照按 nodeID 去重并排序，供一致性哈希环使用。
func sortedNodeIDs(snap cluster.MemberSnapshot) []string {
	set := make(map[string]struct{}, len(snap.Members))
	for _, mem := range snap.Members {
		if mem.NodeID != "" {
			set[mem.NodeID] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for n := range set {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
