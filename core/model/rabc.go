package model

import (
	"github.com/casbin/casbin/v2"
	"github.com/casbin/casbin/v2/model"
	gormadapter "github.com/casbin/gorm-adapter/v2"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"go.uber.org/zap"
)

var (
	enforcer *casbin.Enforcer
)

// InitRabc init rabc
// 初始化RBAC模型，用于定义用户和角色的权限关系
func InitRabc() {
	//modeltext 是casbin的模型文本，用于定义casbin的策略
	modeltext := `
[request_definition]
r = sub, obj, act

[policy_definition]
p = sub, obj, act

[role_definition]
g = _, _

[policy_effect]
e = some(where (p.eft == allow))

[matchers]
m = g(r.sub, p.sub) && keyMatch(r.obj, p.obj) && regexMatch(r.act, p.act)
`
	dbcfg := config.CoreConf.Server.DB
	//根据modeltext创建casbin模型对象，用于定义casbin的策略
	m, err := model.NewModelFromString(modeltext)
	if err != nil {
		log.Panic("NewModelFromString Err", zap.Error(err))
	}
	//根据gormadapter创建数据库适配器，用于去数据库中读取casbin的策略
	a, err := gormadapter.NewAdapter(dbcfg.Drivename, dbcfg.Dsn, true)
	if err != nil {
		log.Panic("NewAdapter Err", zap.Error(err))
	}

	//根据casbin模型对象和数据库适配器对象创建Enforcer权限管理器
	enforcer, err = casbin.NewEnforcer(m, a)
	if err != nil {
		log.Fatal("InitRabc failed", zap.Error(err))
	}

}

// GetEnforcer get casbin auth
func GetEnforcer() *casbin.Enforcer {
	return enforcer
}
