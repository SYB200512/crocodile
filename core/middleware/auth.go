package middleware

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pkg/errors"
	"go.uber.org/zap"

	"github.com/labulaka521/crocodile/common/jwt"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/model"
	"github.com/labulaka521/crocodile/core/utils/resp"
)

const (
	tokenpre = "Bearer "
)

// CheckToken check token is valid
// 检查token是否有效
func CheckToken(token string) (string, string, bool) {
	claims, err := jwt.ParseToken(token)
	if err != nil || claims.UID == "" {
		log.Error("ParseToken failed", zap.Error(err))
		return "", "", false
	}
	// 验证token是否过期
	if !claims.VerifyExpiresAt(time.Now().Unix(), false) {
		log.Error("Token is Expire", zap.String("token", token))
		return "", "", false
	}

	return claims.UID, claims.UserName, true
}

// 权限检查
func checkAuth(c *gin.Context) (pass bool, err error) {
	// 从请求头中获取token，TrimPrefix去掉Bearer前缀,GetHeader获取请求头,Authorization为请求头中的一个字段，用于传递认证信息
	token := strings.TrimPrefix(c.GetHeader("Authorization"), tokenpre)

	if token == "" {
		err = errors.New("invalid token")
		return
	}

	uid, username, pass := CheckToken(token)
	if !pass {
		return false, errors.New("CheckToken failed")
	}

	//将用户ID和用户名设置到上下文，方便后续使用
	c.Set("uid", uid)
	c.Set("username", username)

	ctx, cancel := context.WithTimeout(context.Background(),
		config.CoreConf.Server.DB.MaxQueryTime.Duration)
	defer cancel()

	// 检查用户是否存在
	ok, err := model.Check(ctx, model.TBUser, model.UID, uid)
	if err != nil {
		return false, err
	}
	if !ok {
		log.Error("Check UID not exist", zap.String("uid", uid))
		return false, nil
	}

	role, err := model.QueryUserRule(ctx, uid)
	if err != nil {
		log.Error("QueryUserRule failed", zap.Error(err))
		resp.JSON(c, resp.ErrInternalServer, nil)
		return
	}
	c.Set("role", role)

	requrl := c.Request.URL.Path
	method := c.Request.Method
	// 检查用户是否有权限访问该资源，GetEnforcer获取权限模型，Enforce检查用户是否有权限访问该资源，返回值为bool类型
	enforcer := model.GetEnforcer()
	//调用Enforce方法检查用户是否有权限访问该资源
	return enforcer.Enforce(uid, requrl, method)
}

// excludepath 排除的路径，不需要权限校验
var excludepath = []string{"login", "logout", "install", "websocket"}

// PermissionControl 权限控制middle，检查用户是否有权限访问该资源，返回匿名函数来处理权限校验
func PermissionControl() func(c *gin.Context) {
	return func(c *gin.Context) {
		var (
			code = resp.Success
			err  error
		)
		if c.Request.URL.Path == "/" {
			c.Next()
			return
		}
		for _, url := range excludepath {
			if strings.Contains(c.Request.URL.Path, url) {
				c.Next()
				return
			}
		}
		defer func() {
			c.Set("statuscode", code)
		}()

		// 检查用户是否有权限访问该资源
		pass, err := checkAuth(c)
		if err != nil {
			log.Error("checkAuth failed", zap.Error(err))
			code = resp.ErrUnauthorized
			goto ERR
		}
		if !pass {
			log.Error("checkAuth not pass ")
			code = resp.ErrUnauthorized
			goto ERR
		}

		c.Next()
		return

	ERR:
		// 解析失败返回错误
		c.Writer.Header().Add("WWW-Authenticate", fmt.Sprintf("Bearer realm='%s'", resp.GetMsg(code)))
		resp.JSON(c, resp.ErrUnauthorized, nil)
		c.Abort()
	}
}
