package cmd

import (
	"os"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/alarm"
	"github.com/labulaka521/crocodile/core/config"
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
			//初始化告警
			alarm.InitAlarm()
			//初始化数据库
			err := model.InitDb()
			if err != nil {
				log.Fatal("InitDb failed", zap.Error(err))
			}
			//初始化RBAC权限
			model.InitRabc()
			//异步检查新版本
			go version.CheckLatest() // check new version
		},
		PostRunE: func(cmd *cobra.Command, args []string) error {
			//获取监听器
			lis, err := router.GetListen(define.Server)
			if err != nil {
				log.Fatal("listen failed", zap.Error(err))
			}
			// 初始化调度任务
			err = schedule.Init2()
			if err != nil {
				log.Fatal("init schedule failed", zap.Error(err))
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
