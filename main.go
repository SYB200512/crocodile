package main

import (
	"fmt"

	"github.com/labulaka521/crocodile/core/cmd"
	"github.com/labulaka521/crocodile/core/version"
	"github.com/spf13/cobra"
)

var (
	v string
	c string
	d string
)

// @title Crocidle API
// @version 1.0
// @description Crocodile Swaager JSON API
// @termsOfService https://github.com/labulaka521/crocodile

// @contact.name labulaka521
// @contact.url http://www.swagger.io/support
// @contact.email labulakalia@gmail.com

// @license.name MIT 2.0
// @license.url https://github.com/labulaka521/crocodile/blob/master/LICENSE

// @securityDefinitions.basic BasicAuth
// @securityDefinitions.apikey ApiKeyAuth
// @in header
// @name Authorization
func main() {
	version.Commit = c
	version.Version = v
	version.BuildDate = d
	// 初始化cobra命令
	rootCmd := &cobra.Command{Use: "crocodile"}
	// 添加子命令
	rootCmd.AddCommand(cmd.Client())
	// 添加server命令
	rootCmd.AddCommand(cmd.Server())
	// 添加version命令
	rootCmd.AddCommand(cmd.Version())
	// 添加generatepemkey命令，作用：生成crocodile的pem密钥对
	rootCmd.AddCommand(cmd.GeneratePemKey())
	//rootCmd.Execute()：执行cobra命令
	if err := rootCmd.Execute(); err != nil {
		fmt.Println("rootCmd.Execute failed", err.Error())
	}
}
