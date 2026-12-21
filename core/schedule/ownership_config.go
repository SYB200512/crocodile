package schedule

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/schedule/cluster"
	"go.uber.org/zap"
)

// validateEtcdConfig 对 etcd 模式的调度配置做 fail-fast 校验。
func validateEtcdConfig() error {
	cfg := config.CoreConf.Schedule
	if cfg.NodeID == "" {
		return errors.New("schedule.etcd: nodeid must not be empty")
	}
	if len(cfg.Nodes) != 0 {
		return errors.New("schedule.etcd: nodes must be empty when etcd is enabled")
	}
	if len(cfg.Etcd.Endpoints) == 0 {
		return errors.New("schedule.etcd: endpoints must not be empty")
	}
	for _, ep := range cfg.Etcd.Endpoints {
		if ep == "" {
			return errors.New("schedule.etcd: endpoints contains empty address")
		}
	}
	if cfg.ShardCount < 0 {
		return fmt.Errorf("schedule.etcd: shardcount must be >= 0, got %d", cfg.ShardCount)
	}
	if cfg.NodeVirtuals < 0 {
		return fmt.Errorf("schedule.etcd: nodevirtuals must be >= 0, got %d", cfg.NodeVirtuals)
	}
	if cfg.Etcd.DialTimeout.Duration < 0 {
		return errors.New("schedule.etcd: dialtimeout must be > 0")
	}
	if cfg.Etcd.LeaseTTL.Duration < 0 {
		return errors.New("schedule.etcd: leasettl must be >= 3s")
	}
	if cfg.Etcd.LeaseTTL.Duration > 0 && cfg.Etcd.LeaseTTL.Duration < 3*time.Second {
		return fmt.Errorf("schedule.etcd: leasettl must be >= 3s, got %s", cfg.Etcd.LeaseTTL.Duration)
	}
	return nil
}

func etcdClusterConfig() cluster.Config {
	ec := config.CoreConf.Schedule.Etcd
	return cluster.Config{
		Endpoints:   append([]string(nil), ec.Endpoints...),
		DialTimeout: int64(ec.DialTimeout.Duration / time.Millisecond),
		LeaseTTL:    int64(ec.LeaseTTL.Duration / time.Millisecond),
		KeyPrefix:   ec.KeyPrefix,
	}
}

func generateInstanceID(nodeID string) string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%s-%d", nodeID, time.Now().UnixNano())
	}
	return nodeID + "-" + hex.EncodeToString(b)
}

// startEtcdMode 启动 etcd 动态成员发现与分片选主模式。
func (s *cacheSchedule2) startEtcdMode() error {
	coord, err := cluster.NewEtcdCoordinator(etcdClusterConfig())
	if err != nil {
		return err
	}
	inst := cluster.Member{
		NodeID:     config.CoreConf.Schedule.NodeID,
		InstanceID: generateInstanceID(config.CoreConf.Schedule.NodeID),
		StartUnix:  time.Now().Unix(),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err = coord.Register(ctx, inst)
	cancel()
	if err != nil {
		_ = coord.Close()
		return fmt.Errorf("register member failed: %w", err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	snap, err := coord.Snapshot(ctx2)
	cancel2()
	if err != nil {
		_ = coord.Close()
		return fmt.Errorf("snapshot members failed: %w", err)
	}
	cfg := ownConfig{
		nodeID:       config.CoreConf.Schedule.NodeID,
		instanceID:   inst.InstanceID,
		shardCount:   config.CoreConf.Schedule.ShardCount,
		nodeVirtuals: config.CoreConf.Schedule.NodeVirtuals,
		source:       defaultTaskSource{},
		fenceRepo:    execution.NewMySQLShardFenceRepo(),
		coordFactory: func() (cluster.Coordinator, error) {
			return cluster.NewEtcdCoordinator(etcdClusterConfig())
		},
	}
	m := newOwnershipManager(s, cfg, coord, snap)
	s.own = m
	m.Start()
	go RecvEvent()
	log.Info("etcd schedule mode started",
		zap.String("nodeID", inst.NodeID),
		zap.String("instanceID", inst.InstanceID),
		zap.Int("members", len(snap.Members)),
		zap.Strings("endpoints", config.CoreConf.Schedule.Etcd.Endpoints))
	return nil
}
