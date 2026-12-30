package cmd

import (
	"context"
	"os"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/alarm"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/model"
	"github.com/labulaka521/crocodile/core/router"
	"github.com/labulaka521/crocodile/core/schedule"
	"github.com/labulaka521/crocodile/core/utils/define"
	mylog "github.com/labulaka521/crocodile/core/utils/log"
	"github.com/labulaka521/crocodile/core/version"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

// Server crocodile server
// 挂载子命令 server
// 作用：启动crocodile服务器，监听指定端口，默认端口为8080
func Server() *cobra.Command {
	var (
		cfg string
	)
	cmdServer := &cobra.Command{
		Use:   "server",
		Short: "Start Run crocodile server",
		//初始化配置、日志、告警、数据库、路由、定时任务
		Run: func(cmd *cobra.Command, args []string) {
			//没传配置文件就打印帮助并退出
			if len(cfg) == 0 {
				cmd.Help()
				os.Exit(0)
			}
			//初始化配置
			config.Init(cfg)
			//初始化日志
			mylog.Init()
			if err := config.ValidateServerStartup(config.CoreConf); err != nil {
				log.Fatal("production config check failed", zap.Error(err))
			}
			//初始化告警
			alarm.InitAlarm()
			//初始化数据库
			err := model.InitDb()
			if err != nil {
				log.Fatal("InitDb failed", zap.Error(err))
			}
			// 应用第五阶段数据库迁移；失败则 fail-closed 拒绝启动
			//首先创建一个附带超时取消的上下文ctx，超时时间为MaxQueryTime.Duration
			migrateCtx, migrateCancel := context.WithTimeout(context.Background(),
				config.CoreConf.Server.DB.MaxQueryTime.Duration)
			//方法applyPhase5Migration，应用第五阶段数据库迁移，返回值为error类型，如果应用成功，返回nil，否则返回错误信息
			err = execution.ApplyPhase5Migration(migrateCtx)
			//取消迁移上下文，释放资源
			migrateCancel()
			if err != nil {
				log.Fatal("ApplyPhase5Migration failed", zap.Error(err))
			}
			// 复用 P6 主库可写探测：迁移完成后确认当前连接为可写主库（非 read_only）。
			probeCtx, probeCancel := context.WithTimeout(context.Background(),
				config.CoreConf.Server.DB.MaxQueryTime.Duration)
			//方法CheckWritablePrimary，检查当前连接是否为可写主库，返回值为error类型，如果检查成功，返回nil，否则返回错误信息
			err = execution.CheckWritablePrimary(probeCtx)
			probeCancel()
			if err != nil {
				log.Fatal("MySQL writable primary check failed", zap.Error(err))
			}
			//初始化RBAC权限
			model.InitRabc()
			//异步检查新版本
			go version.CheckLatest() // check new version
		},
		PostRunE: func(cmd *cobra.Command, args []string) error {
			//获取监听器，这里本质就是获取ip:port，用于监听HTTP和gRPC请求
			lis, err := router.GetListen(define.Server)
			if err != nil {
				log.Fatal("listen failed", zap.Error(err))
			}
			// 初始化调度任务
			err = schedule.Init2()
			if err != nil {
				log.Fatal("init schedule failed", zap.Error(err))
			}
			// 第五阶段 P5/P7：Master 启动后始终周期扫描非终态 Root（Queued 晋升、
			// Pending 派发、Running/Unknown 聚合恢复）。即使 LegacyExecutionPath 或
			// DisableNewExecution 开启，也必须继续恢复已存在的新执行链路 Root。
			if config.CoreConf != nil {
				go schedule.NewMasterExecutor().RecoverExecutionsLoop(context.Background())
			}
			// 启动路由
			err = router.Run(define.Server, lis)
			if err != nil {
				log.Error("router.Run error", zap.Error(err))
			}
			return nil
		},
	}
	// 给 server 命令注册一个 -c/--conf 参数，参数值会写进变量 cfg。
	cmdServer.Flags().StringVarP(&cfg, "conf", "c", "", "server config [toml]")
	return cmdServer
}
