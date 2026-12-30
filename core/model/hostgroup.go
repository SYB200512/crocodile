package model

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/common/utils"
	"github.com/labulaka521/crocodile/core/utils/define"
	"github.com/pkg/errors"
	"go.uber.org/zap"
)

// CreateHostgroup create hostgroup
// 创建主机分组，返回值为error类型，如果创建成功，返回nil，否则返回错误信息
func CreateHostgroup(ctx context.Context, name, remark, createByID string, hostids []string) error {
	createsql := `INSERT INTO crocodile_hostgroup (id,name,remark,createByID,hostIDs,createTime,updateTime) VALUES(?,?,?,?,?,?,?)`
	id, err := utils.GetID(ctx)
	if err != nil {
		return fmt.Errorf("utils.GetID failed: %w", err)
	}
	conn, err := db.GetConn(ctx)
	if err != nil {
		return fmt.Errorf("db.Db.GetConn failed: %w", err)
	}
	defer conn.Close()
	//根据新建的db连接，调用PrepareContext方法，准备执行sql语句，返回值为stmt对象
	stmt, err := conn.PrepareContext(ctx, createsql)
	if err != nil {
		return fmt.Errorf("conn.PrepareContext failed: %w", err)
	}
	defer stmt.Close()
	createTime := time.Now().Unix()
	// 执行sql语句，返回值为_, err，同时需要传递参数，参数为主机分组ID、名称、备注、创建人ID、主机ID列表、创建时间、更新时间
	_, err = stmt.ExecContext(ctx,
		id,
		name,
		remark,
		createByID,
		strings.Join(hostids, ","),
		createTime,
		createTime)
	if err != nil {
		return fmt.Errorf("stmt.ExecContext failed: %w", err)
	}
	return nil
}

// ChangeHostGroup change hostgroup
// 根据主机分组ID更新主机分组信息，返回值为error类型，如果更新成功，返回nil，否则返回错误信息
func ChangeHostGroup(ctx context.Context, hostids []string, id, remark string) error {
	changesql := `UPDATE crocodile_hostgroup SET hostIDs=?,remark=?,updateTime=? WHERE id=?`
	conn, err := db.GetConn(ctx)
	if err != nil {
		return fmt.Errorf("db.Db.GetConn failed: %w", err)
	}
	defer conn.Close()
	stmt, err := conn.PrepareContext(ctx, changesql)
	if err != nil {
		return fmt.Errorf("conn.PrepareContext failed: %w", err)
	}
	defer stmt.Close()
	_, err = stmt.ExecContext(ctx,
		strings.Join(hostids, ","),
		remark,
		time.Now().Unix(),
		id,
	)
	if err != nil {
		return fmt.Errorf("stmt.ExecContext failed: %w", err)
	}
	return nil
}

// DeleteHostGroup delete hostgroup
// 根据主机分组ID删除主机分组，返回值为error类型，如果删除成功，返回nil，否则返回错误信息
func DeleteHostGroup(ctx context.Context, id string) error {
	sqldelete := `DELETE FROM crocodile_hostgroup WHERE id=?`
	conn, err := db.GetConn(ctx)
	if err != nil {
		return fmt.Errorf("db.Db.GetConn failed: %w", err)
	}
	defer conn.Close()
	stmt, err := conn.PrepareContext(ctx, sqldelete)
	if err != nil {
		return fmt.Errorf("conn.PrepareContext failed: %w", err)
	}
	defer stmt.Close()
	_, err = stmt.ExecContext(ctx, id)
	if err != nil {
		return fmt.Errorf("stmt.ExecContext failed: %w", err)
	}
	return nil
}

// getHostGroups return hostgroup by id or hostgroupname
// 根据主机分组ID或主机分组名称查询主机分组信息，返回值为 []*define.HostGroup 类型，包含主机分组的所有信息
func getHostGroups(ctx context.Context, id, hgname string, limit, offset int) ([]define.HostGroup, int, error) {
	hgs := []define.HostGroup{}
	getsql := `SELECT 
					hg.id,
					hg.name,
					hg.remark,
					hg.hostIDs,
					hg.createByID,
					u.name,
					hg.createTime,
					hg.updateTime 
				FROM 
					crocodile_hostgroup as hg,crocodile_user as u
				WHERE
					hg.createByID = u.id`
	var count int
	args := []interface{}{}
	if id != "" {
		getsql += " AND hg.id=?"
		args = append(args, id)
	}
	if hgname != "" {
		getsql += " AND hg.name=?"
		args = append(args, hgname)
	}
	if limit > 0 {
		var err error
		count, err = countColums(ctx, getsql, args...)
		if err != nil {
			return hgs, 0, fmt.Errorf("countColums failed: %w", err)
		}
		getsql += " LIMIT ? OFFSET ?"
		args = append(args, limit, offset)
	}

	conn, err := db.GetConn(ctx)
	if err != nil {
		return hgs, 0, fmt.Errorf("db.Db.GetConn failed: %w", err)
	}
	defer conn.Close()
	stmt, err := conn.PrepareContext(ctx, getsql)
	if err != nil {
		return hgs, 0, fmt.Errorf("conn.PrepareContext failed: %w", err)
	}
	defer stmt.Close()
	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		return hgs, 0, fmt.Errorf("stmt.QueryContext failed: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			hg                     define.HostGroup
			addrs                  string
			createTime, updateTime int64
		)
		err := rows.Scan(&hg.ID, &hg.Name, &hg.Remark,
			&addrs, &hg.CreateByUID, &hg.CreateBy, &createTime, &updateTime)
		if err != nil {
			log.Info("Scan result failed", zap.Error(err))
			continue
		}
		hg.HostsID = []string{}
		if addrs != "" {
			hg.HostsID = append(hg.HostsID, strings.Split(addrs, ",")...)

		}
		hg.CreateTime = utils.UnixToStr(createTime)
		hg.UpdateTime = utils.UnixToStr(updateTime)

		hgs = append(hgs, hg)
	}
	return hgs, count, nil
}

// GetHostGroups return all hostgroup
// 查询所有主机分组，返回值为 []*define.HostGroup 类型，包含所有主机分组的所有信息
func GetHostGroups(ctx context.Context, limit, offset int) ([]define.HostGroup, int, error) {
	return getHostGroups(ctx, "", "", limit, offset)
}

// GetHostGroupByID return hostgroup by id
// 根据主机分组ID查询主机分组信息，返回值为 *define.HostGroup 类型，包含主机分组的所有信息
func GetHostGroupByID(ctx context.Context, id string) (*define.HostGroup, error) {
	hostgroups, _, err := getHostGroups(ctx, id, "", 0, 0)
	if err != nil {
		return nil, err
	}
	if len(hostgroups) != 1 {
		err = define.ErrNotExist{Value: id}
		return nil, err
	}
	return &hostgroups[0], nil
}

// GetHostsByHGID return hostgroup's host details
// 根据主机分组ID查询主机分组下的所有主机信息，返回值为 []*define.Host 类型，包含主机的所有信息
func GetHostsByHGID(ctx context.Context, hgid string) ([]*define.Host, error) {
	hostgroup, err := GetHostGroupByID(ctx, hgid)
	if err != nil {
		return nil, err
	}
	if len(hostgroup.HostsID) == 0 {
		return []*define.Host{}, nil
	}
	hosts, err := GetHostByIDS(ctx, hostgroup.HostsID)
	if err != nil {
		return nil, err
	}
	return hosts, nil
}

// GetHostGroupByName return hostgroup by name
// 根据主机分组名称查询主机分组信息，返回值为 *define.HostGroup 类型，包含主机分组的所有信息
func GetHostGroupByName(ctx context.Context, hgname string) (*define.HostGroup, error) {
	hostgroups, _, err := getHostGroups(ctx, "", hgname, 0, 0)
	if err != nil {
		return nil, err
	}

	if len(hostgroups) != 1 {
		return nil, errors.New("can not find hostgroup name: " + hgname)
	}
	return &hostgroups[0], nil
}

// RandHostID return execute worker ip
// 根据主机分组ID随机选择一个主机ID，返回值为string类型，包含主机ID
func RandHostID(hg *define.HostGroup) (string, error) {
	if len(hg.HostsID) == 0 {
		return "", errors.New("Can not find worker host")
	}
	hostid := hg.HostsID[rand.Int()%len(hg.HostsID)]
	return hostid, nil
}
