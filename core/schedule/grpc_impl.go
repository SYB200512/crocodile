package schedule

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"

	"github.com/labulaka521/crocodile/core/utils/resp"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/model"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/pkg/errors"
	"go.uber.org/zap"
	"google.golang.org/grpc/peer"
)

// 本文件实现了两个 gRPC 服务，注意它们运行在不同的进程里：
//
//	TaskService      —— client(worker) 实现，server 调用：把任务下发到执行机上运行
//	HeartbeatService —— server 实现，client 调用：注册节点、定时上报心跳
//
// 通信方向：
//   - client → server：注册（RegistryHost）、心跳（SendHb）
//   - server → client：执行任务（RunTask，流式回传输出）
var (
	// 编译期接口断言：TaskService 必须实现 pb.TaskServer（client 侧服务）
	_ pb.TaskServer = &TaskService{}
	// 编译期接口断言：HeartbeatService 必须实现 pb.HeartbeatServer（server 侧服务）
	_ pb.HeartbeatServer = &HeartbeatService{}
)

var (
	// 包级读写锁，目前代码中没有实际使用（历史预留，Go 允许未使用的包级变量）
	lock sync.RWMutex
)

// TaskService 实现 pb.TaskServer 接口，运行在 client(worker) 侧。
// server 通过 gRPC 调用它，把任务交给本机执行。
type TaskService struct {
	Auth Auth
}

// RunTask 是 Worker 执行接收入口。收到请求后必须先在任何执行器启动之前，
// 通过 MySQL 共享执行台账完成接受事务（fence -> Root -> Node 锁序 + CAS
// Dispatched->Running）；只有 COMMIT 确认成功且决策为 execute 时才启动任务。
// 完整实现见 worker_run.go / worker_query.go。
func (ts *TaskService) RunTask(req *pb.TaskReq, stream pb.Task_RunTaskServer) error {
	return ts.runTaskWithAcceptance(req, stream)
}

// HeartbeatService 实现 pb.HeartbeatServer 接口，运行在 server(调度中心) 侧。
// client 启动时调用 RegistryHost 注册，之后定时调用 SendHb 上报心跳。
type HeartbeatService struct {
	Auth Auth
}

// 真实的业务处理方法，提供给core.pb.go调用,即handler调用的
// RegistryHost 处理 worker 的注册请求（client 启动或重连时调用）。
// 主要步骤：
//  1. 从 gRPC 连接里取真实对端 IP，不信任 client 自己上报的 IP，避免伪造；
//  2. 系统尚未初始化时拒绝注册，让 client 提示需要先完成安装；
//  3. 该 addr 不存在则新建 host 记录，已存在则更新权重/版本/备注（重启场景）；
//  4. client 配置了 hostgroup 时，把本机加入该主机组（已加入则跳过）。
func (hs *HeartbeatService) RegistryHost(ctx context.Context, req *pb.RegistryReq) (*pb.Empty, error) {
	var (
		id string
	)

	// 1. 取真实对端 IP，拼出唯一地址 ip:port（addr 是 host 表的唯一键）
	p, ok := peer.FromContext(ctx)
	if !ok {
		return &pb.Empty{}, errors.New("Registry failed")
	}
	// 从 gRPC 连接里取真实对端 IP，不信任 client 自己上报的 IP，避免伪造；
	ip, _, _ := net.SplitHostPort(p.Addr.String())
	log.Debug("registryHost new worker", zap.Any("req", req))
	req.Ip = ip
	addr := fmt.Sprintf("%s:%d", req.Ip, req.Port)

	// 2. 未完成初始化时拒绝注册，让 client 提示先完成安装
	isinstall, err := model.QueryIsInstall(ctx)
	if err != nil {
		log.Error("model.QueryIsInstall failed", zap.Error(err))
		return &pb.Empty{}, err
	}

	// 2. 未完成初始化时拒绝注册，让 client 提示先完成安装
	if !isinstall {
		return &pb.Empty{}, resp.GetMsgErr(resp.NeedInstall)
	}

	// 3. 按地址判断：首次注册走 INSERT，重启后再次注册走 UPDATE
	host, exist, err := model.ExistAddr(ctx, addr)
	if err != nil {
		return &pb.Empty{}, err
	}
	if !exist {
		id, err = model.RegistryNewHost(ctx, req)
		if err != nil {
			return &pb.Empty{}, err
		}
	} else {
		id = host.ID
		err := model.RegistryToUpdateHost(ctx, req)
		if err != nil {
			return &pb.Empty{}, err
		}
	}

	// 4. client 配置了主机组时，自动把本机加入该主机组
	if req.Hostgroup != "" {
		hg, err := model.GetHostGroupByName(ctx, req.Hostgroup)
		if err != nil {
			// 主机组不存在只记录日志，不影响注册本身
			log.Error("hostgroup not exist,ignore add host to hostrgoup", zap.String("hostgroup", req.Hostgroup))
			return &pb.Empty{}, nil
		}

		// 已经在主机组里就跳过，避免重复追加
		if !strings.Contains(strings.Join(hg.HostsID, ""), id) {
			hg.HostsID = append(hg.HostsID, id)
			err = model.ChangeHostGroup(ctx, hg.HostsID, hg.ID, hg.Remark)
			if err != nil {
				return &pb.Empty{}, err
			}
		}
	}
	log.Info("New Worker Registry Success", zap.String("addr", addr))
	return &pb.Empty{}, err
}

// SendHb 处理 worker 心跳（client 每 15 秒调用一次）。
// 只做两件事：刷新 lastUpdateTimeUnix、更新正在运行的任务列表。
// server 靠 lastUpdateTimeUnix + maxWorkerTTL(20s) 判断节点是否在线；
// 如果 addr 查不到记录（host 被删），会返回错误，client 只记录日志并继续重试心跳。
func (hs *HeartbeatService) SendHb(ctx context.Context, hb *pb.HeartbeatReq) (*pb.Empty, error) {

	// 取真实对端 IP，和注册时保持同样的 addr 组成方式
	p, ok := peer.FromContext(ctx)
	if !ok {
		return &pb.Empty{}, errors.New("get peer failed")
	}
	ip, _, _ := net.SplitHostPort(p.Addr.String())
	log.Debug("recv hearbeat", zap.String("addr", fmt.Sprintf("%s:%d", ip, hb.Port)))
	err := model.UpdateHostHearbeat(ctx, ip, hb.GetPort(), hb.GetRunningTask())
	return &pb.Empty{}, err
}
