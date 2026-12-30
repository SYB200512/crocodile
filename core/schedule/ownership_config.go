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

// etcdClusterConfig 返回 etcd 模式的调度配置。cluster表示etcd集群
func etcdClusterConfig() cluster.Config {
	ec := config.CoreConf.Schedule.Etcd
	return cluster.Config{
		Endpoints:   append([]string(nil), ec.Endpoints...),
		DialTimeout: int64(ec.DialTimeout.Duration / time.Millisecond),
		LeaseTTL:    int64(ec.LeaseTTL.Duration / time.Millisecond),
		KeyPrefix:   ec.KeyPrefix,
	}
}

// generateInstanceID 生成一个随机的实例ID，用于 etcd 模式的调度。
// 生成一个随机的实例ID,格式为nodeID-随机数,用来
func generateInstanceID(nodeID string) string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%s-%d", nodeID, time.Now().UnixNano())
	}
	return nodeID + "-" + hex.EncodeToString(b)
}

// startEtcdMode 启动 etcd 动态成员发现与分片选主模式。
func (s *cacheSchedule2) startEtcdMode() error {
	//创建etcd协调器，根据etcd集群配置创建
	//管理etcd连接与会话，成员注册与发现，监听，分片选主，以及基于etcd事务的fencing token分配
	coord, err := cluster.NewEtcdCoordinator(etcdClusterConfig())
	if err != nil {
		return err
	}
	//构造etcd成员信息，包含节点ID、实例ID、启动时间等信息
	inst := cluster.Member{
		NodeID:     config.CoreConf.Schedule.NodeID,
		InstanceID: generateInstanceID(config.CoreConf.Schedule.NodeID),
		StartUnix:  time.Now().Unix(), //记录启动时间
	}
	//设置超时时间，5秒上下文
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	//注册etcd成员，将当前节点的成员信息注册到etcd集群中
	err = coord.Register(ctx, inst)
	cancel()
	//如果注册失败，关闭etcd协调器
	if err != nil {
		_ = coord.Close()
		return fmt.Errorf("register member failed: %w", err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	//拉取etcd集群中的所有成员快照，包括当前节点的成员信息和其他节点的成员信息
	snap, err := coord.Snapshot(ctx2)
	cancel2()
	if err != nil {
		_ = coord.Close()
		return fmt.Errorf("snapshot members failed: %w", err)
	}
	//构造ownership配置
	cfg := ownConfig{
		nodeID:       config.CoreConf.Schedule.NodeID,       //当前节点的ID
		instanceID:   inst.InstanceID,                       //当前节点的实例ID
		shardCount:   config.CoreConf.Schedule.ShardCount,   //分片数量
		nodeVirtuals: config.CoreConf.Schedule.NodeVirtuals, //节点虚拟数量
		source:       defaultTaskSource{},                   //任务数据源，LoadAll 内部就是
		fenceRepo:    execution.NewMySQLShardFenceRepo(),    //分片 fence 仓库，用于执行层的 fencing，防止失权旧主继续写/执行
		coordFactory: func() (cluster.Coordinator, error) {
			return cluster.NewEtcdCoordinator(etcdClusterConfig())
		}, //工厂函数，ownershipManager 内部需要时再新建 etcd 协调器
	}

	//创建所有权管理器，组装调度器 s(任务调度器）、ownConfig配置、协调器、初始快照
	m := newOwnershipManager(s, cfg, coord, snap)
	//将所有权管理器赋值给调度器 s，用于后续的调度操作
	s.own = m
	//启动所有权管理器，开始监听etcd集群中的事件
	//启动loaderLoop/queryLoop/loop
	m.Start()
	//启动事件订阅，监听etcd集群中的事件
	go RecvEvent()
	log.Info("etcd schedule mode started",
		zap.String("nodeID", inst.NodeID),
		zap.String("instanceID", inst.InstanceID),
		zap.Int("members", len(snap.Members)),
		zap.Strings("endpoints", config.CoreConf.Schedule.Etcd.Endpoints))
	return nil
}
