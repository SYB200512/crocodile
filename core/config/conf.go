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
