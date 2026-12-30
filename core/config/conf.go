package config

import (
	"fmt"
	"os"
	"time"

	"github.com/BurntSushi/toml"
)

var (
	// CoreConf crocodile conf
	CoreConf *coreConf
)

// Init 初始化配置
func Init(conf string) {
	//解析配置文件，将配置解析到CoreConf结构体中
	_, err := toml.DecodeFile(conf, &CoreConf)
	if err != nil {
		fmt.Printf("Err %v", err)
		os.Exit(1)
	}
}

type coreConf struct {
	SecretToken string
	Log         Log
	Cert        Cert
	Server      Server
	Client      Client
	Notify      Notify
	Schedule    Schedule
}

// Log Config
type Log struct {
	LogPath    string
	MaxSize    int
	Compress   bool
	MaxAge     int
	MaxBackups int
	LogLevel   string
	Format     string
}

// Cert tls cert
type Cert struct {
	Enable   bool
	CertFile string
	KeyFile  string
}

// Server crocodile server config
type Server struct {
	Port        int
	MaxHTTPTime duration
	DB          db
	Redis       redis
}

type db struct {
	Drivename    string
	Dsn          string
	MaxIdle      int
	MaxConn      int
	MaxQueryTime duration
}

type redis struct {
	Addr     string
	PassWord string
}

// Schedule 调度核心配置
type Schedule struct {
	// WheelFireChanSize 时间轮触发通道容量（背压缓冲），<=0 取默认值
	WheelFireChanSize int
	// WorkerNum 内部执行池 worker 数量，<=0 取默认值
	WorkerNum int
	// NodeID 当前 Master 节点 ID，非空时启用任务分片；为空表示单节点/不分片模式
	NodeID string
	// Nodes 静态 Master 节点列表，所有 Master 必须完全一致
	Nodes []string
	// ShardCount 逻辑分片数量，0 取默认 256，负数报错（生产环境应固定）
	ShardCount int
	// NodeVirtuals 每个 Master 在一致性哈希环上的虚拟节点数量，0 取默认 1000，负数报错
	NodeVirtuals int
	// Etcd etcd 集群配置，启用后使用动态成员发现与分片选主
	Etcd Etcd
	// LegacyExecutionPath 显式回退到旧 Redis 锁 + 三字段 TaskReq 派发路径（仅兼容排障，
	// 默认 false；旧路径不提供共享幂等/fencing 保证，开启后新 Root/Node 路径停用）
	LegacyExecutionPath bool
	// DisableNewExecution P7 灰度进入闸门：true 时停止新任务进入调度（定时/手动/
	// API 新 Root 创建），但不影响已存在 Root 的恢复、取消、重试、补偿与终态聚合
	DisableNewExecution bool
	// ExecutionRecoveryInterval Master 执行台账恢复扫描周期，<=0 时默认 30s
	ExecutionRecoveryInterval duration
	// ExecutionRecoveryPageSize 恢复扫描单页 Root 数量，<=0 时默认 100
	ExecutionRecoveryPageSize int
	// ExecutionRecoveryMaxPerRound 恢复扫描单轮最多处理的 Root 数量，<=0 时默认 200
	ExecutionRecoveryMaxPerRound int
	// ExecutionRecoveryConcurrency 单个 Master 恢复扫描并发处理 Root 的上限，<=0 时默认 4
	ExecutionRecoveryConcurrency int
	// ExecutionUnknownLongThreshold Unknown 持续多久视为长时间未收敛（仅监控告警），<=0 时默认 5m
	ExecutionUnknownLongThreshold duration
	// MisfirePolicy 停机恢复策略：skip（默认，跳过停机期间错过的计划时刻）或
	// catchup_once（只补跑最近一次错过的计划时刻）。
	// 该字段是唯一的行为开关：下方数值配置的 0 值表示「取默认值」，不表示禁用补跑。
	MisfirePolicy string
	// MisfireHorizon 补跑回溯窗口，超出窗口的历史时刻不补跑，<=0 时默认 24h
	MisfireHorizon duration
	// MisfireCatchupMaxPerRound 单轮补跑上限，<=0 时默认 200
	MisfireCatchupMaxPerRound int
	// MisfireCatchupConcurrency 补跑 Worker 数量（固定），<=0 时默认 4
	MisfireCatchupConcurrency int
	// MisfireCatchupRatePerSecond 补跑派发速率上限（次/秒），<=0 时默认 20
	MisfireCatchupRatePerSecond int
	// MisfireStartupDelay 启动后延迟多久开始补跑扫描，<=0 时默认 10s
	MisfireStartupDelay duration
}

// Etcd etcd 配置
type Etcd struct {
	Enable      bool
	Endpoints   []string
	DialTimeout duration
	LeaseTTL    duration
	KeyPrefix   string
}

// Client crocodile client config
type Client struct {
	Port        int
	ServerAddrs []string
	ServerPort  int
	HostGroup   string
	Weight      int
	Remark      string
	// WorkerID 可选；为空时使用 hostname:port 作为稳定的 Worker 身份
	WorkerID string
	// LeaseTTL Worker 接受任务后的租约 TTL，<=0 时默认 30s
	LeaseTTL duration
	// AllowLegacyUnidentifiedTask 显式允许旧 Master 无执行身份请求走兼容旧路径（默认 false，
	// 禁止静默绕过 Fence 校验；开启后该路径标记为无共享幂等/fencing 保证）
	AllowLegacyUnidentifiedTask bool
	// ResultSpoolDir 是 Worker 执行结果本地暂存目录（MySQL 写回失败后持久化重试）。
	// 为空时使用系统临时目录下的 crocodile-worker-results；该目录不是权威执行状态。
	ResultSpoolDir string
	// DB Worker 共享执行台账使用的权威 MySQL 主库连接（rw，必须为可写主库）
	DB db
}

type duration struct {
	time.Duration
}

// UnmarshalText parse 10s to time.Time
func (d *duration) UnmarshalText(text []byte) error {
	var err error
	d.Duration, err = time.ParseDuration(string(text))
	return err
}

// Notify send msg to user
type Notify struct {
	Email    email
	DingDing dingding
	Slack    slack
	Telegram telegram
	WeChat   wechat
	WebHook  webhook
}

type email struct {
	Enable     bool
	SMTPHost   string
	Port       int
	UserName   string
	Password   string
	From       string
	TLS        bool
	Anonymous  bool
	SkipVerify bool
}

type dingding struct {
	Enable      bool
	WebHook     string
	SecureLevel int
	Secret      string
}

type slack struct {
	Enable  bool
	WebHook string
}

type telegram struct {
	Enable   bool
	BotToken string
}

type wechat struct {
	Enable      bool
	CropID      string
	AgentID     int
	AgentSecret string
}

type webhook struct {
	Enable     bool
	WebHookURL string
}
