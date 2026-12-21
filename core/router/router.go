package router

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/labulaka521/crocodile/core/config"
	ginSwagger "github.com/swaggo/gin-swagger"
	"github.com/swaggo/gin-swagger/swaggerFiles"

	"github.com/gin-contrib/pprof"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/middleware"
	"github.com/labulaka521/crocodile/core/router/api/v1/host"
	"github.com/labulaka521/crocodile/core/router/api/v1/hostgroup"
	"github.com/labulaka521/crocodile/core/router/api/v1/install"
	"github.com/labulaka521/crocodile/core/router/api/v1/notify"
	"github.com/labulaka521/crocodile/core/router/api/v1/task"
	"github.com/labulaka521/crocodile/core/router/api/v1/user"
	"github.com/labulaka521/crocodile/core/schedule"
	"github.com/labulaka521/crocodile/core/utils/asset"
	"github.com/labulaka521/crocodile/core/utils/define"

	assetfs "github.com/elazarl/go-bindata-assetfs"
	"github.com/gin-gonic/gin"
	_ "github.com/labulaka521/crocodile/core/docs" // init swagger docs
	"github.com/soheilhy/cmux"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// 初始化HTTP路由
func NewHTTPRouter() *http.Server {
	//gin.SetMode("release")
	//创建Gin路由实例
	router := gin.New()

	// 配置静态文件服务
	fs := &assetfs.AssetFS{
		Asset:     asset.Asset,
		AssetDir:  asset.AssetDir,
		AssetInfo: asset.AssetInfo,
		Prefix:    "web/crocodile",
	}

	// 配置静态文件服务
	router.StaticFS("/crocodile", fs)
	// 配置静态文件服务，将 /static 路径下的文件重定向到 /crocodile/static 路径下
	router.GET("/static/*url", func(c *gin.Context) {
		pre, exist := c.Params.Get("url")
		if !exist {
			return
		}
		c.Redirect(http.StatusMovedPermanently, "/crocodile/static"+pre)
	})
	// 配置静态文件服务，将 /favicon.ico 路径下的文件重定向到 /crocodile/favicon.ico 路径下
	router.GET("/favicon.ico", func(c *gin.Context) {
		c.Redirect(http.StatusMovedPermanently, "/crocodile/favicon.ico")
	})
	// 配置静态文件服务，将 /index.html 路径下的文件重定向到 /crocodile 路径下
	router.GET("/index.html", func(c *gin.Context) {
		c.Redirect(http.StatusMovedPermanently, "/crocodile")
	})

	// 配置pprof路由
	pprof.Register(router)
	// 配置swagger路由
	router.GET("/swagger/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))
	//gin.SetMode(gin.ReleaseMode)
	// 配置中间件
	router.Use(gin.Recovery(), middleware.ZapLogger(), middleware.PermissionControl(), middleware.Oprtation())

	// 配置API路由
	v1 := router.Group("/api/v1")
	// 配置用户路由
	ru := v1.Group("/user")
	{
		ru.POST("/registry", user.RegistryUser) // only admin // 管理员创建了新的用户。。。
		ru.GET("/info", user.GetUser)
		ru.GET("/all", user.GetUsers)             // only admin
		ru.PUT("/admin", user.AdminChangeUser)    // only admin  // 管理员修改了某某用户
		ru.DELETE("/admin", user.AdminDeleteUser) // only admin  // 管理员删除普通用户
		ru.PUT("/info", user.ChangeUserInfo)      // 某某修改了个人信息
		ru.POST("/login", user.LoginUser)
		ru.POST("/logout", user.LogoutUser) // 某某注销登陆
		ru.GET("/select", user.GetSelect)
		ru.GET("/alarmstatus", user.GetAlarmStatus)
		ru.GET("/operate", user.GetOperateLog)
	}
	// 配置主机分组路由
	rhg := v1.Group("/hostgroup")
	{
		rhg.GET("", hostgroup.GetHostGroups)
		rhg.POST("", hostgroup.CreateHostGroup)
		rhg.PUT("", hostgroup.ChangeHostGroup)
		rhg.DELETE("", hostgroup.DeleteHostGroup)
		rhg.GET("/select", hostgroup.GetSelect)
		rhg.GET("/hosts", hostgroup.GetHostsByIHGID)
	}
	// 配置任务路由
	rt := v1.Group("/task")
	{
		rt.GET("", task.GetTasks)
		rt.GET("/info", task.GetTask)
		rt.POST("", task.CreateTask)
		rt.POST("/clone", task.CloneTask)
		rt.PUT("", task.ChangeTask)
		rt.DELETE("", task.DeleteTask)
		rt.PUT("/run", task.RunTask)
		rt.POST("/manual", task.RunManualAPI)
		rt.POST("/retry/root", task.RunRetryRootAPI)
		rt.POST("/retry/node", task.RunRetryNodeAPI)
		rt.POST("/compensate", task.RunCompensateAPI)
		rt.PUT("/kill", task.KillTask)
		rt.GET("/running", task.GetRunningTask)
		rt.DELETE("/log", task.CleanTaskLog)
		rt.GET("/log", task.LogTask)
		rt.GET("/log/tree", task.LogTreeData)
		rt.GET("/log/websocket", task.RealRunTaskLog)
		rt.GET("/status/websocket", task.RealRunTaskStatus)

		rt.GET("/cron", task.ParseCron)
		rt.GET("/select", task.GetSelect)
	}
	// 配置主机路由
	rh := v1.Group("/host")
	{
		rh.GET("", host.GetHost)
		rh.PUT("/stop", host.ChangeHostState)
		rh.DELETE("", host.DeleteHost)
		rh.GET("/select", host.GetSelect)
	}
	// 配置通知路由
	rn := v1.Group("/notify")
	{
		rn.GET("", notify.GetNotify)
		rn.PUT("", notify.ReadNotify)
	}
	// 配置安装路由
	ri := v1.Group("/install")
	{
		ri.GET("/status", install.QueryIsInstall)
		ri.POST("", install.StartInstall)
		ri.GET("/version", install.QueryVersion)
	}
	// if nor find router, will rediret to /crocodile/
	// 配置NoRouter路由，将所有未匹配的路由重定向到 /crocodile/ 路径下
	router.NoRoute(func(c *gin.Context) {
		c.Redirect(http.StatusMovedPermanently, "/crocodile/")
	})
	// 配置HTTP服务器
	httpSrv := &http.Server{
		Handler: router,
		// ReadTimeout:  config.CoreConf.Server.MaxHTTPTime.Duration,
		// WriteTimeout: config.CoreConf.Server.MaxHTTPTime.Duration,
	}
	return httpSrv
}

// GetListen get listen addr by server or client
// 根据运行模式获取监听地址,返回一个net.Listener
// 如果是server模式，返回一个TCP监听器，用于监听HTTP和gRPC请求，这里就是ip:port
// 如果是client模式，返回一个TCP监听器，用于监听gRPC请求，这里addr就是端口号
func GetListen(mode define.RunMode) (net.Listener, error) {
	var (
		addr string
	)
	switch mode {
	case define.Server:
		if os.Getenv("PORT") != "" {
			addr = ":" + os.Getenv("PORT")
		} else {
			addr = fmt.Sprintf(":%d", config.CoreConf.Server.Port)
		}

	case define.Client:
		addr = fmt.Sprintf(":%d", config.CoreConf.Client.Port)

	default:
		return nil, errors.New("Unsupport mode")
	}

	lis, err := net.Listen("tcp", addr)

	return lis, err
}

// Run start run http or grpc Server
// 根据运行模式启动HTTP或gRPC服务器
func Run(mode define.RunMode, lis net.Listener) error {
	var (
		gRPCServer *grpc.Server
		httpServer *http.Server
		err        error
		m          cmux.CMux
	)

	// 配置gRPC服务器
	gRPCServer, err = schedule.NewgRPCServer(mode)
	if err != nil {
		return err
	}

	//创建cmux多路复用器，一定会配置gRPC路由，根据运行模式配置HTTP路由
	m = cmux.New(lis)
	if mode == define.Server {
		httpServer = NewHTTPRouter()
		httpL := m.Match(cmux.HTTP1Fast())
		go httpServer.Serve(httpL)
		log.Info("start run http server", zap.String("addr", lis.Addr().String()))
	}
	// 配置gRPC路由
	// 匹配所有gRPC请求，将它们路由到gRPC服务器
	grpcL := m.Match(cmux.Any())
	go gRPCServer.Serve(grpcL)
	log.Info("start run grpc server", zap.String("addr", lis.Addr().String()))

	//deploy heroku need custom port
	//if mode == define.Server {
	//	grpclis, err := net.Listen("tcp", ":8080")
	//	if err != nil {
	//		log.Error("net.Listen failed", zap.Error(err))
	//		return err
	//	}
	//	go gRPCServer.Serve(grpclis)
	//	log.Info("start run grpc server", zap.String("addr", grpclis.Addr().String()))
	//} else {
	//	grpcL := m.Match(cmux.Any())
	//	go gRPCServer.Serve(grpcL)
	//	log.Info("start run grpc server", zap.String("addr", lis.Addr().String()))
	//}

	//启动异步函数，用于关闭连接和优雅关闭服务器
	go tryDisConn(gRPCServer, httpServer, mode)
	//多路复用器的server方法，用于监听和处理请求，根据请求的协议和路径将它们路由到对应的处理函数，
	//所以这里是启动监听器，等待请求到达，返回err或nil
	return m.Serve()
}

// tryDisConn will close grpc and http conn
// if time rather than 10s, will immediately close
// 尝试关闭gRPC服务器和HTTP服务器的连接
func tryDisConn(gRPCServer *grpc.Server, httpServer *http.Server, mode define.RunMode) {

	signals := make(chan os.Signal, 1)

	signal.Notify(signals, os.Interrupt, os.Kill, syscall.SIGKILL,
		syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGILL, syscall.SIGTRAP,
		syscall.SIGABRT,
	)

	select {
	case sig := <-signals:
		go func() {
			select {
			case <-time.After(time.Second * 10):
				log.Warn("Shutdown gracefully timeout, application will shutdown immediately.")
				os.Exit(0)
			}
		}()
		log.Info(fmt.Sprintf("get signal %s, application will shutdown.", sig))
		schedule.DoStopConn(mode)

		// g := errgroup.Group{}
		log.Debug("Start Stop GrpcServer")
		gRPCServer.Stop()
		if mode == define.Server {
			log.Debug("Start Stop HttpServer")
			httpServer.Shutdown(context.Background())
		}
		// g.Wait()
		//time.Sleep(time.Second * 11)
		os.Exit(0)
	}

}
