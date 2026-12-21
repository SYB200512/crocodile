package cmd

import (
	"net"
	"os"
	"strconv"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/router"
	"github.com/labulaka521/crocodile/core/schedule"
	"github.com/labulaka521/crocodile/core/utils/define"
	mylog "github.com/labulaka521/crocodile/core/utils/log"
	"github.com/labulaka521/crocodile/core/version"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

// client函数：启动crocodile client服务，作用是监听client端口，等待server连接
func Client() *cobra.Command {
	var (
		cfg string
	)
	cmdClient := &cobra.Command{
		Use:   "client",
		Short: "Start Run crocodile client",
		//初始化配置
		Run: func(cmd *cobra.Command, args []string) {
			if len(cfg) == 0 {
				_ = cmd.Help()
				os.Exit(0)
			}
			config.Init(cfg)
			mylog.Init()
			if err := config.ValidateWorkerStartup(config.CoreConf); err != nil {
				log.Fatal("production worker config check failed", zap.Error(err))
			}
			//初始化worker
			schedule.InitWorker()
			if !schedule.WorkerRuntimeReady() {
				log.Fatal("worker startup self-check failed (MySQL writable primary / phase5 schema / spool)")
			}
		},
		//
		PostRunE: func(cmd *cobra.Command, args []string) error {
			//获取监听器，客户端监听端口接收server命令
			lis, err := router.GetListen(define.Client)
			if err != nil {
				return err
			}
			//获取监听端口
			_, port, _ := net.SplitHostPort(lis.Addr().String())
			//将端口字符串转换为整数
			intport, _ := strconv.Atoi(port)
			//异步向server注册，注册客户端信息，
			go schedule.RegistryClient(version.Version, intport)
			//启动服务，根据运行模式启动gRPC服务或HTTP服务和gRPC服务同时启动
			err = router.Run(define.Client, lis)
			if err != nil {
				log.Error("router.Run error", zap.Error(err))
			}
			return nil
		},
	}
	// 给 client 命令注册一个 -c/--conf 参数，参数值会写进变量 cfg。
	cmdClient.Flags().StringVarP(&cfg, "conf", "c", "", "server config [toml]")
	return cmdClient
}
