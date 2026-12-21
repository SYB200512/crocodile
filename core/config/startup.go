package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ValidateServerStartup 校验生产 Master/Server 启动所需的关键配置与本地
// 持久化/安全约束。P6 已提供 MySQL 主库写探测与 Spool 运行期检查，本函数
// 只做配置层 fail-fast，不重复连接探测。
func ValidateServerStartup(conf *coreConf) error {
	if conf == nil {
		return errors.New("production config: missing core config")
	}
	if strings.TrimSpace(conf.SecretToken) == "" {
		return errors.New("production config: secret_token must not be empty")
	}
	if conf.Server.Port <= 0 || conf.Server.Port > 65535 {
		return fmt.Errorf("production config: server.port must be in 1..65535, got %d", conf.Server.Port)
	}
	if err := validateDBConfig("server.db", conf.Server.DB); err != nil {
		return err
	}
	if strings.TrimSpace(conf.Server.Redis.Addr) == "" {
		return errors.New("production config: server.redis.addr must not be empty")
	}
	sched := conf.Schedule
	if strings.TrimSpace(sched.NodeID) == "" {
		return errors.New("production config: schedule.nodeid must not be empty")
	}
	if sched.ShardCount < 0 {
		return fmt.Errorf("production config: schedule.shardcount must be >= 0, got %d", sched.ShardCount)
	}
	if sched.NodeVirtuals < 0 {
		return fmt.Errorf("production config: schedule.nodevirtuals must be >= 0, got %d", sched.NodeVirtuals)
	}
	if sched.Etcd.Enable {
		if len(sched.Nodes) != 0 {
			return errors.New("production config: schedule.nodes must be empty when schedule.etcd.enable=true")
		}
		if len(sched.Etcd.Endpoints) == 0 {
			return errors.New("production config: schedule.etcd.endpoints must not be empty when etcd is enabled")
		}
		for _, ep := range sched.Etcd.Endpoints {
			if strings.TrimSpace(ep) == "" {
				return errors.New("production config: schedule.etcd.endpoints contains empty address")
			}
		}
		if sched.Etcd.DialTimeout.Duration < 0 {
			return errors.New("production config: schedule.etcd.dialtimeout must be > 0")
		}
		if sched.Etcd.LeaseTTL.Duration < 0 ||
			(sched.Etcd.LeaseTTL.Duration > 0 && sched.Etcd.LeaseTTL.Duration < 3*time.Second) {
			return errors.New("production config: schedule.etcd.leasettl must be >= 3s")
		}
		if kp := strings.TrimSpace(sched.Etcd.KeyPrefix); kp != "" && !strings.HasPrefix(kp, "/") {
			return errors.New("production config: schedule.etcd.keyprefix must start with '/' when set")
		}
	} else if len(sched.Nodes) > 0 {
		seen := make(map[string]bool, len(sched.Nodes))
		containsSelf := false
		for _, n := range sched.Nodes {
			n = strings.TrimSpace(n)
			if n == "" {
				return errors.New("production config: schedule.nodes contains empty node id")
			}
			if seen[n] {
				return fmt.Errorf("production config: schedule.nodes contains duplicate node id %q", n)
			}
			seen[n] = true
			if n == sched.NodeID {
				containsSelf = true
			}
		}
		if !containsSelf {
			return fmt.Errorf("production config: schedule.nodeid %q is not present in schedule.nodes", sched.NodeID)
		}
	}
	if err := validateMisfireConfig(sched); err != nil {
		return err
	}
	return nil
}

// validateMisfireConfig 校验停机恢复（Misfire）配置。空值/0 表示使用默认值，
// 显式配置非法时启动失败并给出可定位的错误信息。
func validateMisfireConfig(sched Schedule) error {
	switch policy := strings.ToLower(strings.TrimSpace(sched.MisfirePolicy)); policy {
	case "", "skip", "catchup_once":
	default:
		return fmt.Errorf("production config: schedule.misfirepolicy must be one of [skip, catchup_once], got %q", sched.MisfirePolicy)
	}
	if h := sched.MisfireHorizon.Duration; h != 0 {
		if h < time.Minute || h > 30*24*time.Hour {
			return fmt.Errorf("production config: schedule.misfirehorizon must be in 1m..720h, got %s", h)
		}
	}
	if n := sched.MisfireCatchupMaxPerRound; n < 0 || n > 100000 {
		return fmt.Errorf("production config: schedule.misfirecatchupmaxperround must be in 0..100000, got %d", n)
	}
	if n := sched.MisfireCatchupConcurrency; n < 0 || n > 256 {
		return fmt.Errorf("production config: schedule.misfirecatchupconcurrency must be in 0..256, got %d", n)
	}
	if n := sched.MisfireCatchupRatePerSecond; n < 0 || n > 10000 {
		return fmt.Errorf("production config: schedule.misfirecatchupratepersecond must be in 0..10000, got %d", n)
	}
	if d := sched.MisfireStartupDelay.Duration; d < 0 || d > 10*time.Minute {
		return fmt.Errorf("production config: schedule.misfirestartupdelay must be in 0s..10m, got %s", d)
	}
	return nil
}

// ValidateWorkerStartup 校验生产 Worker 启动所需的关键配置、身份、本地结果
// Spool 持久化目录与旧协议安全开关；AllowLegacyUnidentifiedTask 在生产被禁止。
func ValidateWorkerStartup(conf *coreConf) error {
	if conf == nil {
		return errors.New("production worker config: missing core config")
	}
	c := conf.Client
	if c.Port <= 0 || c.Port > 65535 {
		return fmt.Errorf("production worker config: client.port must be in 1..65535, got %d", c.Port)
	}
	if len(c.ServerAddrs) == 0 {
		return errors.New("production worker config: client.serveraddrs must not be empty")
	}
	for _, addr := range c.ServerAddrs {
		if strings.TrimSpace(addr) == "" {
			return errors.New("production worker config: client.serveraddrs contains empty address")
		}
	}
	workerID := strings.TrimSpace(c.WorkerID)
	if workerID == "" {
		return errors.New("production worker config: client.workerid must be configured explicitly")
	}
	if workerID != c.WorkerID {
		return errors.New("production worker config: client.workerid must not contain leading/trailing whitespace")
	}
	if c.LeaseTTL.Duration < 0 {
		return errors.New("production worker config: client.leasettl must be >= 10s")
	}
	if c.LeaseTTL.Duration > 0 && c.LeaseTTL.Duration < 10*time.Second {
		return fmt.Errorf("production worker config: client.leasettl must be >= 10s, got %s", c.LeaseTTL.Duration)
	}
	if c.AllowLegacyUnidentifiedTask {
		return errors.New("production worker config: client.allowlegacyunidentifiedtask=true is forbidden in production (old Master + new Worker is unsafe)")
	}
	if err := validateDBConfig("client.db", c.DB); err != nil {
		return err
	}
	spoolDir := strings.TrimSpace(c.ResultSpoolDir)
	if spoolDir == "" {
		return errors.New("production worker config: client.resultspooldir must be a durable non-temporary directory")
	}
	if spoolDir != c.ResultSpoolDir {
		return errors.New("production worker config: client.resultspooldir must not contain leading/trailing whitespace")
	}
	if err := ensureDurableSpoolDir(spoolDir); err != nil {
		return err
	}
	return nil
}

func validateDBConfig(name string, cfg db) error {
	if strings.TrimSpace(cfg.Dsn) == "" {
		return fmt.Errorf("production config: %s.dsn must not be empty", name)
	}
	driver := strings.ToLower(strings.TrimSpace(cfg.Drivename))
	if driver != "" && driver != "mysql" {
		return fmt.Errorf("production config: %s.drivename must be mysql, got %q", name, cfg.Drivename)
	}
	if cfg.MaxConn <= 0 {
		return fmt.Errorf("production config: %s.maxconn must be > 0, got %d", name, cfg.MaxConn)
	}
	if cfg.MaxIdle < 0 || cfg.MaxIdle > cfg.MaxConn {
		return fmt.Errorf("production config: %s.maxidle must be in 0..maxconn (%d), got %d", name, cfg.MaxConn, cfg.MaxIdle)
	}
	if cfg.MaxQueryTime.Duration <= 0 {
		return fmt.Errorf("production config: %s.maxquerytime must be > 0", name)
	}
	return nil
}

func ensureDurableSpoolDir(dir string) error {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("production worker config: resolve resultspooldir: %w", err)
	}
	if isPathUnderDir(abs, os.TempDir()) {
		return fmt.Errorf("production worker config: resultspooldir %q must not be the system temporary directory", abs)
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return fmt.Errorf("production worker config: create resultspooldir %q: %w", abs, err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return fmt.Errorf("production worker config: stat resultspooldir %q: %w", abs, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("production worker config: resultspooldir %q is not a directory", abs)
	}
	if isPathUnderDir(abs, os.TempDir()) {
		return fmt.Errorf("production worker config: resultspooldir %q must not be the system temporary directory", abs)
	}
	probe, err := os.CreateTemp(abs, ".crocodile-spool-probe-*")
	if err != nil {
		return fmt.Errorf("production worker config: resultspooldir %q is not writable: %w", abs, err)
	}
	probeName := probe.Name()
	_ = probe.Close()
	_ = os.Remove(probeName)
	return nil
}

func isPathUnderDir(path, dir string) bool {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	if resolved, err := filepath.EvalSymlinks(absPath); err == nil {
		absPath = resolved
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return false
	}
	if resolved, err := filepath.EvalSymlinks(absDir); err == nil {
		absDir = resolved
	}
	rel, err := filepath.Rel(absDir, absPath)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)))
}
