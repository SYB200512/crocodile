package db

import (
	"context"
	"database/sql"
	"errors"
	"time"

	_ "github.com/go-sql-driver/mysql" // registry sqlite3 deive
	_ "github.com/mattn/go-sqlite3"    // registry  mysql drive
)

var (
	_db *sql.DB
)

// dbCfg 数据库配置
// 作用：定义数据库连接池的配置参数
type dbCfg struct {
	DriveName         string        // 数据库驱动名称，mysql或sqlite3
	Dsn               string        // 数据库连接字符串，mysql或sqlite3的连接字符串
	MaxIdleConnection int           // 最大空闲连接数
	MaxOpenConnection int           // 最大打开连接数
	MaxQueryTime      time.Duration // 最大查询超时时间
}

// GetConn from db conn pool
// 作用：从数据库连接池获取一个数据库连接
func GetConn(ctx context.Context) (*sql.Conn, error) {
	if _db == nil {
		return nil, errors.New("db: not initialized")
	}
	return _db.Conn(ctx)
}

// Option is function option
// 作用：定义数据库连接池的配置参数
type Option func(*dbCfg)

// Drivename set dbCfg drive name
// 作用：设置数据库驱动名称，mysql或sqlite3
func Drivename(drivename string) Option {
	return func(dbcfg *dbCfg) {
		dbcfg.DriveName = drivename
	}
}

// Dsn set dbCfg conn addr
// 作用：设置数据库连接字符串，mysql或sqlite3的连接字符串
func Dsn(dsn string) func(*dbCfg) {
	return func(dbcfg *dbCfg) {
		dbcfg.Dsn = dsn
	}
}

// MaxIdleConnection set max connection in db pool
// 作用：设置最大空闲连接数
func MaxIdleConnection(idle int) Option {
	return func(dbcfg *dbCfg) {
		dbcfg.MaxIdleConnection = idle
	}
}

// MaxOpenConnection set max connection in db pool
// 作用：设置最大打开连接数
func MaxOpenConnection(open int) Option {
	return func(dbcfg *dbCfg) {
		dbcfg.MaxOpenConnection = open
	}
}

// MaxQueryTime set sql conn exec max timeout
// 作用：设置最大查询超时时间
func MaxQueryTime(query time.Duration) Option {
	return func(dbcfg *dbCfg) {
		dbcfg.MaxQueryTime = query
	}
}

// defaultdbOption default db option
// 作用：返回默认的数据库连接池配置参数
func defaultdbOption() *dbCfg {
	return &dbCfg{
		DriveName:         "sqlite3",
		Dsn:               "sqlite3.db",
		MaxIdleConnection: 10,
		MaxOpenConnection: 5,
		MaxQueryTime:      3,
	}
}

// NewDb create new db conn pool
// 作用：创建一个新的数据库连接池，根据配置参数初始化数据库连接池
// 参数：opts - 数据库连接池的配置参数
func NewDb(opts ...Option) (err error) {

	dbcfg := defaultdbOption()
	for _, opt := range opts {
		opt(dbcfg)
	}
	_db, err = sql.Open(dbcfg.DriveName, dbcfg.Dsn)
	if err != nil {
		return err
	}
	_db.SetMaxOpenConns(dbcfg.MaxOpenConnection)
	_db.SetMaxIdleConns(dbcfg.MaxIdleConnection)
	err = _db.Ping()
	return err
}

// CloseDb 关闭当前全局连接池，主要供测试隔离与进程内重建连接使用。
func CloseDb() {
	if _db == nil {
		return
	}
	_ = _db.Close()
	_db = nil
}
