package schedule

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"

	"github.com/labulaka521/crocodile/core/utils/resp"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/model"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/tasktype"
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
	// 本机正在运行的任务表，只在 client(worker) 进程里有意义，
	// 由 InitWorker 在 client 启动时初始化
	runningtask *runningcache
)

// InitWorker 初始化本机运行任务表。
// 只在 client 模式启动时调用（见 core/cmd/client.go），server 进程用不到它。
func InitWorker() {
	//
	runningtask = &runningcache{
		running: make(map[string]context.CancelFunc),
	}
}

// runningcache 记录本机正在执行的任务：taskID -> 取消函数。
// 心跳会把它上报给 server，server 据此知道这台 worker 手上在跑哪些任务。
type runningcache struct {
	sync.RWMutex
	running map[string]context.CancelFunc
}

// Add 任务开始执行时登记，并保存取消函数，方便后续中断任务。
func (t *runningcache) Add(id string, taskcancel context.CancelFunc) {
	t.Lock()
	t.running[id] = taskcancel
	t.Unlock()
}

// Del 任务结束时移除登记，避免心跳继续上报已完成的任务。
func (t *runningcache) Del(id string) {
	t.Lock()
	delete(t.running, id)
	t.Unlock()
}

// GetRunningTasks 返回当前正在运行的任务 ID 列表，心跳时上报给 server。
func (t *runningcache) GetRunningTasks() []string {
	runningtasks := []string{}
	t.RLock()
	for taskname := range t.running {
		runningtasks = append(runningtasks, taskname)
	}
	t.RUnlock()
	return runningtasks
}

// Cancel 取消指定任务的 context。
// 注意：目前没有调用方；进程退出时 DoStopConn（见 grpc.go）是直接遍历
// running map 调用取消函数，而不是走这个方法。
func (t *runningcache) Cancel(id string) {
	t.RLock()
	taskcancel, ok := t.running[id]
	t.RUnlock()
	if !ok {
		return
	}
	taskcancel()
}

// TaskService 实现 pb.TaskServer 接口，运行在 client(worker) 侧。
// server 通过 gRPC 调用它，把任务交给本机执行。
type TaskService struct {
	Auth Auth
}

// RunTask方法属于TaskService的实现方法，用于执行一个任务，并把执行输出通过gRPC流实时回传给server。
//
// 处理流程：
//  1. 按 TaskType 构造执行器（shell/python/http...），失败就把错误文本发回并结束；
//  2. 从 gRPC 流的 context 派生任务 context，流断开/超时会自动取消任务，避免孤儿进程；
//  3. 把任务登记到 runningtask，方法返回时 defer 清理；
//  4. 启动执行器，循环读取输出，每 1KB 一块用 stream.Send 回传；
//  5. 读到 io.EOF 表示正常结束；读失败则补发一条带默认失败码的信息。
//
// 注意：本方法始终返回 nil，执行是否失败由输出内容和退出码告诉 server。
func (ts *TaskService) RunTask(req *pb.TaskReq, stream pb.Task_RunTaskServer) error {
	// 1. 根据任务类型拿到对应的执行器
	r, err := tasktype.GetDataRun(req)
	if err != nil {
		// 构造执行器失败也要通过流告诉 server
		err = stream.Send(&pb.TaskResp{Resp: []byte(err.Error())})
		if err != nil {
			log.Error("Send failed", zap.Error(err))
		}
		return nil
	}
	log.Info("recv new task", zap.Any("taskid", req.GetTaskId()), zap.String("codetype", r.Type()))

	// 2. 任务 context 继承自流 context：server 断开连接时任务会被取消
	taskctx, taskcancel := context.WithCancel(stream.Context())

	// 3. 登记运行中的任务，方法返回（任务结束/失败/取消）时自动移除
	runningtask.Add(req.GetTaskId(), taskcancel)
	defer runningtask.Del(req.GetTaskId())

	// 4. 启动任务，执行器返回一个输出流（stdout/stderr 合并）
	out := r.Run(taskctx)
	defer out.Close()

	var buf = make([]byte, 1024)
	for {
		// 读取执行器输出，每 1KB 一块,n 是读取到的字节数量,buf 是读取到的字节片
		n, err := out.Read(buf)
		if err != nil {
			if err == io.EOF {
				// 读到 EOF 表示任务正常结束
				return nil
			}
			// 读取输出失败：发送一条带默认失败退出码的信息，然后结束
			log.Error("Read failed From", zap.Error(err))
			// 发送一条带默认失败退出码的信息，然后结束
			err = stream.Send(&pb.TaskResp{Resp: []byte(err.Error() + fmt.Sprintf("%3d", tasktype.DefaultExitCode))})
			if err != nil {
				log.Error("Send failed", zap.Error(err))
			}
			return nil
		}
		if n > 0 {
			// 将读取到的字符串转换为pb.TaskResp结构体
			resp := pb.TaskResp{Resp: buf[:n]}
			// 发送这一块输出给 server
			err = stream.Send(&resp)
			if err != nil {
				log.Error("stream.Send failed", zap.Error(err))
				return nil
			}
		}
	}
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
