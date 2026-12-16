package schedule

import (
	"context"
	"math/rand"
	"os"
	"sync"
	"time"

	"errors"

	grpc_middleware "github.com/grpc-ecosystem/go-grpc-middleware"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/cert"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/middleware"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/utils/define"
	"github.com/labulaka521/crocodile/core/utils/resp"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const (
	// RPC connect timeout
	defaultRPCTimeout = time.Second * 3
	// worker send hearbeat ttl
	defaultHearbeatInterval         = time.Second * 15 // maxWorkerTTL int64 = 20
	defaultLastFailHearBeatInterval = time.Second * 3
	// max retry get host time for func Next
	defaultMaxRetryGetWorkerHost = 3
)

var (
	// grpc conn pool
	//声明变量cachegRPCConnM，用于缓存grpc连接池
	cachegRPCConnM *cachegRPCConn
	// stop sent hearbeat to server
	//声明结构体通道 clentstophb，用于停止发送心跳
	clentstophb chan struct{}
)

// 初始化grpc连接池
func init() {
	cachegRPCConnM = &cachegRPCConn{
		conn: make(map[string]*grpc.ClientConn),
	}
	clentstophb = make(chan struct{}, 1)
}

// gRPC连接池结构体
type cachegRPCConn struct {
	sync.RWMutex
	conn map[string]*grpc.ClientConn
}

// getgRPCClientConn return conn or nil
// 作用：根据地址获取grpc连接池中的连接，如果连接不存在或状态不是就绪，关闭关闭连接
// 返回值：grpc连接
func (cg *cachegRPCConn) getgRPCClientConn(addr string) *grpc.ClientConn {
	cg.Lock()
	conn, exist := cg.conn[addr]
	cg.Unlock()
	if exist && conn.GetState() == connectivity.Ready {
		return conn
	}
	if conn != nil {
		conn.Close()
	}

	return nil
}

// addgRPCClientConn add conn to conn pool
// 作用：将grpc连接添加到连接池中
// 参数：addr，连接地址
// 参数：conn，grpc连接
func (cg *cachegRPCConn) addgRPCClientConn(addr string, conn *grpc.ClientConn) {
	cg.Lock()
	cg.conn[addr] = conn
	cg.Unlock()
}

// getgRPCConn Get Grpc Client Conn
// 作用：根据地址获取grpc连接池中的连接，如果连接不存在或状态不是就绪，关闭关闭连接
// 参数：ctx，上下文
// 参数：addr，连接地址
// 返回值：grpc连接，错误
func getgRPCConn(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	// 从连接池中获取连接
	conn := cachegRPCConnM.getgRPCClientConn(addr)
	if conn != nil {
		return conn, nil
	}
	var (
		c   credentials.TransportCredentials
		err error
	)

	// 配置grpc连接选项
	dialoptions := []grpc.DialOption{
		grpc.WithPerRPCCredentials(
			&Auth{SecretToken: config.CoreConf.SecretToken},
		),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(16 * 1024 * 1024)), // 16M
		grpc.WithBlock(),
		// grpc.WithKeepaliveParams(keepalive.ClientParameters{}),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{MaxDelay: time.Second * 2}, MinConnectTimeout: time.Second * 2}),
	}

	//如果启用了TLS，配置grpc客户端使用TLS凭证，用于加密通信。就类似于HTTP的HTTPS证书
	if config.CoreConf.Cert.Enable {
		c, err = credentials.NewClientTLSFromFile(config.CoreConf.Cert.CertFile, cert.ServerName)
		if err != nil {
			log.Error("credentials.NewClientTLSFromFile failed", zap.Error(err))
			return nil, err
		}
		dialoptions = append(dialoptions, grpc.WithTransportCredentials(c))
	} else {
		dialoptions = append(dialoptions, grpc.WithInsecure())
	}

	//给grpc连接添加超时时间，防止连接超时
	rpcctx, cancel := context.WithTimeout(context.Background(), defaultRPCTimeout)
	defer cancel()
	// grpc.DialContext：根据地址和选项连接grpc服务器，返回grpc连接
	conn, err = grpc.DialContext(rpcctx, addr, dialoptions...)
	if err != nil {
		return nil, err
	}
	cachegRPCConnM.addgRPCClientConn(addr, conn)
	return conn, nil
}

// NewgRPCServer new gRPC server
// 作用：创建grpc服务器
// 参数：mode，运行模式
// 返回值：grpc服务器，错误
func NewgRPCServer(mode define.RunMode) (*grpc.Server, error) {
	//配置grpc服务器选项，类似于HTTP的中间件，这里是添加了recoveryInterceptor、loggerInterceptor、checkSecretInterceptor拦截器
	serveroptions := []grpc.ServerOption{
		grpc_middleware.WithUnaryServerChain(
			//处理panic异常，返回一个grpc错误
			middleware.RecoveryInterceptor,
			//记录所有grpc请求相关日志，包括请求方法、请求路径、请求IP、请求体大小、响应状态码、响应体大小
			middleware.LoggerInterceptor,
			//检查所有grpc请求的token是否有效，无效则返回一个grpc错误
			middleware.CheckSecretInterceptor,
		),
		//设置最大接收消息大小为16MB
		grpc.MaxRecvMsgSize(16 * 1024 * 1024),
		// grpc.KeepaliveParams(keepalive.ServerParameters{
		// 	MaxConnectionIdle: 5 * time.Minute, // <--- This fixes it!
		// }),
	}
	//如果启用了TLS，配置grpc服务器使用TLS凭证，用于加密通信。就类似于HTTP的HTTPS证书
	if config.CoreConf.Cert.Enable {
		c, err := credentials.NewServerTLSFromFile(config.CoreConf.Cert.CertFile, config.CoreConf.Cert.KeyFile)
		if err != nil {
			log.Error("credentials.NewServerTLSFromFile failed", zap.Error(err))
			return nil, err
		}
		//添加TLS凭证到grpc服务器选项
		serveroptions = append(serveroptions, grpc.Creds(c))

	}
	//auth: 认证信息，用于认证rpc请求是否有效
	auth := Auth{SecretToken: config.CoreConf.SecretToken}
	//新建gRPC server
	grpcserver := grpc.NewServer(serveroptions...)
	//根据运行模式，注册不同的服务
	switch mode {
	case define.Server:
		pb.RegisterHeartbeatServer(grpcserver, &HeartbeatService{Auth: auth})
	case define.Client:
		pb.RegisterTaskServer(grpcserver, &TaskService{Auth: auth})
	}
	return grpcserver, nil
}

// Auth check rpc request valid
// 结构体Auth，用于认证rpc请求是否有效
type Auth struct {
	SecretToken string
}

// GetRequestMetadata implement PerRPCCredentials interface
// 作用：根据上下文获取请求元数据，用于认证
// 参数：ctx，上下文
// 参数：uri，请求URI
// 返回值：请求元数据，错误
// 说明：如果认证失败，会返回错误
func (a *Auth) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"secret_token": a.SecretToken,
	}, nil
}

// RequireTransportSecurity indicates whether the credentials requires
// transport security.
// 作用：判断是否需要传输安全
// 返回值：是否需要传输安全
func (a *Auth) RequireTransportSecurity() bool {
	return config.CoreConf.Cert.Enable
}

// try Get grpc client conn
// Scheduling Algorithm
// - random
// - LeastTask
// - Weight
// - roundRobin
// get rpc conn
// 作用：根据下一个worker host获取grpc连接
// 参数：ctx，上下文
// 参数：next，获取下一个worker host的函数
// 返回值：grpc连接，错误
func tryGetRCCConn(ctx context.Context, next Next) (*grpc.ClientConn, error) {
	var (
		err  error
		conn *grpc.ClientConn
	)
	for i := 0; i < defaultMaxRetryGetWorkerHost; i++ {
		host := next()
		if host == nil {
			err = errors.New("Can't Get Valid Worker Host")
			continue
		}
		conn, err = getgRPCConn(ctx, host.Addr)
		if err != nil {
			log.Error("GetRpcConn failed", zap.Error(err))
			continue
		}
		// when only conn is Ready, direct return this conn,otherse
		if conn.GetState() == connectivity.Ready {
			return conn, nil
		}
		conn.Close()
	}
	return nil, err
}

// RegistryClient registry client to server
// 作用：将客户端注册到调度中心
// 参数：version，客户端版本
// 参数：port，客户端端口
func RegistryClient(version string, port int) {

	// 随机数种子，用于随机选择调度中心地址
	rand.Seed(time.Now().UnixNano())
	var (
		// cancel   context.CancelFunc
		// ctx      context.Context
		lastaddr string // 上次连接的调度中心地址，用于避免重复连接
	)

	for {
		// ctx, cancel = context.WithTimeout(context.Background(), defaultRPCTimeout)
		//选取随机的调度中心地址
		addrs := config.CoreConf.Client.ServerAddrs
		if len(addrs) == 0 {
			log.Error("server addrs is empty")
			// cancel()
			return
		}
		// 遏机选择一个调度中心地址，避免重复连接上次连接的调度中心
		for {
			getaddr := addrs[rand.Int()%len(addrs)]
			// 避免重复连接上次连接的调度中心
			if getaddr != lastaddr || len(addrs) == 1 {
				lastaddr = getaddr
				break
			}
		}
		//建立gRPC连接,
		conn, err := getgRPCConn(context.Background(), lastaddr)
		if err != nil {
			log.Error("getgRPCConn failed", zap.Error(err))
			time.Sleep(time.Second)

			continue
		}

		//创建gRPC客户端，
		hbClient := pb.NewHeartbeatClient(conn)

		//构造注册请求，包含本机信息（端口、主机名、版本、主机组、权重、备注）注册到调度中心
		hostname, _ := os.Hostname()
		regHost := pb.RegistryReq{
			Port:      int32(port),
			Hostname:  hostname,
			Version:   version,
			Hostgroup: config.CoreConf.Client.HostGroup,
			Weight:    int32(config.CoreConf.Client.Weight),
			Remark:    config.CoreConf.Client.Remark,
		}

		// 注册客户端到调度中心
		_, err = hbClient.RegistryHost(context.Background(), &regHost)
		if err != nil {
			log.Error("registry client failed", zap.Error(err))
			time.Sleep(time.Second)
			continue

		}

		log.Info("host registry success", zap.String("server", lastaddr))

		// 发送心跳
		// 每隔默认心跳间隔发送一次心跳
		timer := time.NewTimer(defaultHearbeatInterval)
		cannotconn := 0
		for {
			select {
			case <-timer.C:
				ctx, cancel := context.WithTimeout(context.Background(), defaultRPCTimeout)
				hbreq := &pb.HeartbeatReq{
					Port:        int32(port),
					RunningTask: runningtask.GetRunningTasks(),
				}

				_, err := hbClient.SendHb(ctx, hbreq)
				if err != nil {
					cancel()
					err := DealRPCErr(err)
					if err.Error() == resp.GetMsgErr(resp.ErrRPCUnavailable).Error() {
						if cannotconn > 1 {
							// 断开超过两次重新在别的调度中心注册
							if len(config.CoreConf.Client.ServerAddrs) >= 2 {
								log.Debug("can not conn server,change other server")
								conn.Close()
								goto Next
							}
						} else {
							cannotconn++
						}
					}
					log.Error("client.SendHb failed", zap.Error(err))
					timer.Reset(defaultLastFailHearBeatInterval)
					continue
				}
				cannotconn = 0
				cancel()
				log.Debug("send hearbeat success", zap.String("server", lastaddr))
				timer.Reset(defaultHearbeatInterval)
			case <-clentstophb:
				log.Info("Stop Send HearBeat")
				timer.Stop()
				return
			}
		}
	Next:
		time.Sleep(time.Second)
	}
}

// send client will send hearbt to server, let scheduler center know it is alive
// func sendhb(client pb.HeartbeatClient, port int) error {
// 	log.Info("start send hearbeat to server")
// 	timer := time.NewTimer(time.Millisecond)

// 	cannotconn := 0
// 	for {
// 		select {
// 		case <-timer.C:
// 			ctx, cancel := context.WithTimeout(context.Background(), defaultRPCTimeout)
// 			hbreq := &pb.HeartbeatReq{
// 				Port:        int32(port),
// 				RunningTask: runningtask.GetRunningTasks(),
// 			}
// 			_, err := client.SendHb(ctx, hbreq)
// 			if err != nil {
// 				cancel()
// 				err := DealRPCErr(err)

// 				if err.Error() == resp.GetMsgErr(resp.ErrRPCUnavailable).Error() {
// 					if cannotconn > 2 {
// 						// 断开超过两次
// 						// 重新在别的调度中心注册
// 						if len(config.CoreConf.Client.ServerAddrs) >= 2 {
// 							log.Debug("can not conn server,change other server")
// 							return err
// 						}
// 					} else {
// 						cannotconn++
// 					}
// 				}
// 				log.Error("client.SendHb failed", zap.Error(err))
// 				timer.Reset(defaultLastFailHearBeatInterval)
// 				continue
// 			}
// 			cannotconn = 0
// 			cancel()
// 			log.Debug("Send HearBeat Success")
// 			timer.Reset(defaultHearbeatInterval)

// 		case <-clentstophb:
// 			log.Info("Stop Send HearBeat")
// 			timer.Stop()
// 			return errStopHearBeat
// 		}
// 	}
// }

// DealRPCErr change rpc error to err code
// 作用：将rpc错误转换为错误码
// 参数：err，rpc错误
// 返回值：错误码
// 说明：如果错误码是已知的，会返回错误码；否则返回原始错误码
func DealRPCErr(err error) error {
	statusErr, ok := status.FromError(err)
	if ok {
		switch statusErr.Code() {
		case codes.DeadlineExceeded:
			return resp.GetMsgErr(resp.ErrCtxDeadlineExceeded)
		case codes.Canceled:
			return resp.GetMsgErr(resp.ErrCtxCanceled)
		case codes.Unauthenticated:
			return resp.GetMsgErr(resp.ErrRPCUnauthenticated)
		case codes.Unavailable:
			return resp.GetMsgErr(resp.ErrRPCUnavailable)
		}
	}
	return err
}

// DoStopConn will cancel all running task and close grpc conn
// 作用：根据运行模式关闭所有运行中的任务和grpc连接
// 参数：mode，运行模式
// 说明：根据运行模式，关闭所有运行中的任务和grpc连接
func DoStopConn(mode define.RunMode) {
	if mode == define.Server {
		for id, t := range Cron2.ts {
			// sch.running = false
			Cron2.deletetask(id)
			if t.ctxcancel != nil {
				t.ctxcancel()
			}
		}
		Cron2.Shutdown()
	}

	if mode == define.Client {
		close(clentstophb)
		for _, taskcancel := range runningtask.running {
			taskcancel()
		}
	}
	for _, conn := range cachegRPCConnM.conn {
		conn.Close()
	}
}
