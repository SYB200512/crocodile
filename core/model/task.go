package model

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/common/utils"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/tasktype"
	"github.com/labulaka521/crocodile/core/utils/define"
	"go.uber.org/zap"
)

var (
	// ErrTaskNotFound indicates crocodile_task has no row for the task id.
	ErrTaskNotFound = errors.New("model: task not found")
	// ErrTaskVersionConflict indicates the expected/old task version no longer
	// matches; the transaction was rolled back without incrementing version.
	ErrTaskVersionConflict = errors.New("model: task version conflict")
)

// CreateTask create task
// 创建一个任务，返回值为error类型，如果创建成功，返回nil，否则返回错误信息
func CreateTask(ctx context.Context, id, name string, tasktype define.TaskType, taskData interface{}, run bool,
	parentTaskIds []string, parentRunParallel bool, childTaskIds []string, childRunParallel bool,
	cronExpr string, timeout int, alarmUserIds []string, routePolicy define.RoutePolicy, expectCode int,
	expectContent string, alarmStatus define.AlarmStatus, createByID, hostGroupID, remark string) error {
	createsql := `INSERT INTO crocodile_task 
					(id,
					name,
					taskType,
					taskData,
					run,
					parentTaskIds,
					parentRunParallel,
					childTaskIds,
					childRunParallel,
					cronExpr,
					timeout,
					alarmUserIds,
					routePolicy,
					expectCode,
					expectContent,
					alarmStatus,
					createByID,
					hostGroupID,
					remark,
					createTime,
					updateTime,
					version)
				VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	conn, err := db.GetConn(ctx)
	if err != nil {
		return fmt.Errorf("db.GetConn failed: %w", err)
	}
	defer conn.Close()
	// 准备SQL语句，防止SQL注入
	stmt, err := conn.PrepareContext(ctx, createsql)
	if err != nil {
		return fmt.Errorf("conn.PrepareContext failed: %w", err)
	}
	defer stmt.Close()
	createTime := time.Now().Unix()
	taskdata, err := json.Marshal(taskData)
	if err != nil {
		return fmt.Errorf("json.Marshal taskData failed: %w", err)
	}

	//ExecContext: 执行SQL语句，返回影响的行数
	// 如果执行失败，返回错误信息
	_, err = stmt.ExecContext(ctx,
		id,
		name,
		tasktype,
		string(taskdata),
		run,
		strings.Join(parentTaskIds, ","),
		parentRunParallel,
		strings.Join(childTaskIds, ","),
		childRunParallel,
		cronExpr,
		timeout,
		strings.Join(alarmUserIds, ","),
		routePolicy,
		expectCode,
		expectContent,
		alarmStatus,
		createByID,
		hostGroupID,
		remark,
		createTime,
		createTime,
		1, // 首次创建任务 version=1
	)
	if err != nil {
		return fmt.Errorf("stmt.ExecContext failed: %w", err)
	}

	return nil
}

// ChangeTask change task
// 更新一个任务，返回值为error类型，如果更新成功，返回nil，否则返回错误信息。
// 定义变更与 version+1 在同一主库事务内完成：先 SELECT ... FOR UPDATE 锁定任务行，
// 再以旧版本条件更新；任何失败回滚且不推进版本。
func ChangeTask(ctx context.Context, id string, run bool, tasktype define.TaskType, taskData interface{},
	parentTaskIds []string, parentRunParallel bool, childTaskIds []string, childRunParallel bool,
	cronExpr string, timeout int, alarmUserIds []string, routePolicy define.RoutePolicy, expectCode int,
	expectContent string, alarmStatus define.AlarmStatus, hostGroupID, remark string) error {
	_, err := changeTask(ctx, id, nil, run, tasktype, taskData,
		parentTaskIds, parentRunParallel, childTaskIds, childRunParallel,
		cronExpr, timeout, alarmUserIds, routePolicy, expectCode,
		expectContent, alarmStatus, hostGroupID, remark)
	return err
}

// ChangeTaskWithVersion updates a task only when its current version equals
// expectedVersion, incrementing version by 1 atomically. It returns the new
// version. A stale expectedVersion returns ErrTaskVersionConflict without any
// persisted change.
func ChangeTaskWithVersion(ctx context.Context, id string, expectedVersion int64, run bool, tasktype define.TaskType, taskData interface{},
	parentTaskIds []string, parentRunParallel bool, childTaskIds []string, childRunParallel bool,
	cronExpr string, timeout int, alarmUserIds []string, routePolicy define.RoutePolicy, expectCode int,
	expectContent string, alarmStatus define.AlarmStatus, hostGroupID, remark string) (int64, error) {
	if expectedVersion < 1 {
		return 0, ErrTaskVersionConflict
	}
	return changeTask(ctx, id, &expectedVersion, run, tasktype, taskData,
		parentTaskIds, parentRunParallel, childTaskIds, childRunParallel,
		cronExpr, timeout, alarmUserIds, routePolicy, expectCode,
		expectContent, alarmStatus, hostGroupID, remark)
}

func changeTask(ctx context.Context, id string, expectedVersion *int64, run bool, tasktype define.TaskType, taskData interface{},
	parentTaskIds []string, parentRunParallel bool, childTaskIds []string, childRunParallel bool,
	cronExpr string, timeout int, alarmUserIds []string, routePolicy define.RoutePolicy, expectCode int,
	expectContent string, alarmStatus define.AlarmStatus, hostGroupID, remark string) (int64, error) {
	taskdata, err := json.Marshal(taskData)
	if err != nil {
		return 0, fmt.Errorf("json.Marshal taskData failed: %w", err)
	}
	changesql := `UPDATE crocodile_task 
					SET hostGroupID=?,
						run=?,
						taskType=?,
						taskData=?,
						parentTaskIds=?,
						parentRunParallel=?,
						childTaskIds=?,
						childRunParallel=?,
						cronExpr=?,
						timeout=?,
						alarmUserIds=?,
						routePolicy=?,
						expectCode=?,
						expectContent=?,
						alarmStatus=?,
						remark=?,
						version=version+1,
						updateTime=?
					WHERE id=? AND version=?`
	var newVersion int64
	err = execution.WithMasterTx(ctx, func(tx *sql.Tx) error {
		var current int64
		err := tx.QueryRowContext(ctx,
			"SELECT version FROM crocodile_task WHERE id = ? FOR UPDATE", id).Scan(&current)
		if err == sql.ErrNoRows {
			return ErrTaskNotFound
		}
		if err != nil {
			return fmt.Errorf("select task version failed: %w", err)
		}
		if expectedVersion != nil && *expectedVersion != current {
			return ErrTaskVersionConflict
		}
		updateTime := time.Now().Unix()
		res, err := tx.ExecContext(ctx, changesql,
			hostGroupID,
			run,
			tasktype,
			string(taskdata),
			strings.Join(parentTaskIds, ","),
			parentRunParallel,
			strings.Join(childTaskIds, ","),
			childRunParallel,
			cronExpr,
			timeout,
			strings.Join(alarmUserIds, ","),
			routePolicy,
			expectCode,
			expectContent,
			alarmStatus,
			remark,
			updateTime,
			id,
			current,
		)
		if err != nil {
			return fmt.Errorf("update task failed: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("task update rows affected failed: %w", err)
		}
		if affected != 1 {
			return ErrTaskVersionConflict
		}
		newVersion = current + 1
		return nil
	})
	if err != nil {
		return 0, err
	}
	return newVersion, nil
}

// DeleteTask delete task
// 删除一个任务，返回值为error类型，如果删除成功，返回nil，否则返回错误信息
func DeleteTask(ctx context.Context, id string) error {
	deletesql := `DELETE FROM crocodile_task WHERE id=?`
	conn, err := db.GetConn(ctx)
	if err != nil {
		return fmt.Errorf("db.GetConn failed: %w", err)
	}
	defer conn.Close()
	stmt, err := conn.PrepareContext(ctx, deletesql)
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

// TaskIsUse check a task is other task's parent task ids or child task
// 检查一个任务是否被其他任务引用，返回值为int类型
// 如果任务被其他任务引用，返回引用次数，否则返回0
func TaskIsUse(ctx context.Context, taskid string) (int, error) {
	querysql := `select count(*) from crocodile_task WHERE id!=? AND (parentTaskIds LIKE ? OR childTaskIds LIKE ?) `
	conn, err := db.GetConn(ctx)
	if err != nil {
		return 0, fmt.Errorf("db.GetConn failed: %w", err)
	}
	defer conn.Close()
	stmt, err := conn.PrepareContext(ctx, querysql)
	if err != nil {
		return 0, fmt.Errorf("conn.PrepareContext failed: %w", err)
	}
	defer stmt.Close()
	var count int
	likequery := "%" + taskid + "%"
	err = stmt.QueryRowContext(ctx, taskid, likequery, likequery).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("stmt.QueryRowContext failed: %w", err)
	}
	return count, nil
}

// GetTasks get all tasks
// 获取所有任务，返回值为[]define.GetTask类型
// 如果没有任务，返回空切片
func GetTasks(ctx context.Context, offset, limit int, name, presearchname, createby string) ([]define.GetTask, int, error) {
	return getTasks(ctx, nil, name, offset, limit, true, presearchname, createby)
}

// GetTaskByID get task by id
func GetTaskByID(ctx context.Context, id string) (*define.GetTask, error) {
	tasks, _, err := getTasks(ctx, []string{id}, "", 0, 0, true, "", "")
	if err != nil {
		return nil, err
	}
	if len(tasks) != 1 {
		err = define.ErrNotExist{Value: id}
		log.Error("get taskid failed", zap.Error(err))
		return nil, err
	}
	return &tasks[0], nil
}

// GetTaskByName get task by id
// 根据任务名称获取任务，返回值为*define.GetTask类型
// 如果任务不存在，返回nil
func GetTaskByName(ctx context.Context, name string) (*define.GetTask, error) {
	tasks, _, err := getTasks(ctx, nil, name, 0, 0, true, "", "")
	if err != nil {
		return nil, err
	}
	if len(tasks) != 1 {
		err = define.ErrNotExist{Value: name}
		log.Error("get taskname failed", zap.Error(err))
		return nil, err
	}
	return &tasks[0], nil
}

// getTasks get takls by id
// 根据任务ID列表获取任务，返回值为[]define.GetTask类型
// 如果没有任务，返回空切片
func getTasks(ctx context.Context,
	ids []string,
	name string,
	offset,
	limit int,
	first bool, /*Preventing endless loops*/
	presearchname,
	createbyid string) ([]define.GetTask, int, error) {
	getsql := `SELECT t.id,
					t.name,
					t.tasktype,
					t.taskdata,
					t.run,
					t.parentTaskIds,
					t.parentRunParallel,
					t.childTaskIds,
					t.childRunParallel,
					t.cronExpr,
					t.timeout,
					t.alarmUserIds,
					t.routePolicy,
					t.expectCode,
					t.expectContent,
					t.alarmStatus,
					u.name,
					t.createByID,
					hg.name,
					t.hostGroupID,
					t.remark,
					t.createTime,
					t.updateTime
				FROM 
					crocodile_task as t,crocodile_user as u,crocodile_hostgroup as hg 
				WHERE
					t.createByID = u.id AND t.hostGroupID = hg.id`
	args := []interface{}{}
	var count int
	if len(ids) != 0 {
		getsql += " AND ("
		querys := []string{}
		for _, id := range ids {
			querys = append(querys, "t.id=?")
			args = append(args, id)
		}
		getsql += strings.Join(querys, " OR ")
		getsql += ")"
	}
	if name != "" {
		getsql += " AND t.name=?"
		args = append(args, name)
	}
	if presearchname != "" {
		getsql += " AND t.name LIKE ?"
		args = append(args, presearchname+"%")
	}
	if createbyid != "" {
		getsql += " AND t.createByID=?"
		args = append(args, createbyid)
	}
	tasks := []define.GetTask{}
	if limit > 0 {
		var err error
		count, err = countColums(ctx, getsql, args...)
		if err != nil {
			return tasks, 0, fmt.Errorf("countColums failed: %w", err)
		}
		getsql += " LIMIT ? OFFSET ?"
		args = append(args, limit, offset)
	}
	conn, err := db.GetConn(ctx)
	if err != nil {
		return tasks, 0, fmt.Errorf("db.GetConn failed: %w", err)
	}
	defer conn.Close()
	stmt, err := conn.PrepareContext(ctx, getsql)
	if err != nil {
		return tasks, 0, fmt.Errorf("conn.PrepareContext failed: %w", err)
	}
	defer stmt.Close()

	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		return tasks, 0, fmt.Errorf("stmt.QueryContext failed: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		t := define.GetTask{}
		var (
			parentTaskIds, childTaskIds string
			createTime, updateTime      int64
			taskdata                    string
			alarmUserids                string
		)

		err = rows.Scan(&t.ID,
			&t.Name,
			&t.TaskType,
			&taskdata,
			&t.Run,
			&parentTaskIds,
			&t.ParentRunParallel,
			&childTaskIds,
			&t.ChildRunParallel,
			&t.Cronexpr,
			&t.Timeout,
			&alarmUserids,
			&t.RoutePolicy,
			&t.ExpectCode,
			&t.ExpectContent,
			&t.AlarmStatus,
			&t.CreateBy,
			&t.CreateByUID,
			&t.HostGroup,
			&t.HostGroupID,
			&t.Remark,
			&createTime,
			&updateTime,
		)
		if err != nil {
			log.Error("rows.Scan ", zap.Error(err))
			continue
		}
		t.CreateTime = utils.UnixToStr(createTime)
		t.UpdateTime = utils.UnixToStr(updateTime)
		t.AlarmUserIds = []string{}
		if alarmUserids != "" {
			t.AlarmUserIds = append(t.AlarmUserIds, strings.Split(alarmUserids, ",")...)
			users, _, err := GetUsers(ctx, t.AlarmUserIds, 0, 0)
			if err != nil {
				log.Error("GetUsers ids failed", zap.Strings("uids", t.AlarmUserIds))
			}
			t.AlarmUserIdsDesc = make([]string, 0, len(t.AlarmUserIds))
			for _, user := range users {
				t.AlarmUserIdsDesc = append(t.AlarmUserIdsDesc, user.Name)
			}
		}
		t.ParentTaskIds = []string{}
		t.ParentTaskIdsDesc = []string{}
		if parentTaskIds != "" {
			t.ParentTaskIds = append(t.ParentTaskIds, strings.Split(parentTaskIds, ",")...)
			if first {
				ptasks, _, err := getTasks(ctx, t.ParentTaskIds, "", 0, 0, false, "", "")
				if err != nil {
					log.Error("getTasks failed", zap.Error(err))
				}
				for _, task := range ptasks {
					t.ParentTaskIdsDesc = append(t.ParentTaskIdsDesc, task.Name)
				}
			}

		}
		t.ChildTaskIds = []string{}
		t.ChildTaskIdsDesc = []string{}
		if childTaskIds != "" {
			t.ChildTaskIds = append(t.ChildTaskIds, strings.Split(childTaskIds, ",")...)
			if first {
				ctasks, _, err := getTasks(ctx, t.ChildTaskIds, "", 0, 0, false, "", "")
				if err != nil {
					log.Error("getTasks failed", zap.Error(err))
				}
				for _, task := range ctasks {
					t.ChildTaskIdsDesc = append(t.ChildTaskIdsDesc, task.Name)
				}
			}

		}
		req := pb.TaskReq{
			TaskType: int32(t.TaskType),
			TaskData: []byte(taskdata),
		}
		t.TaskData, err = tasktype.GetDataRun(&req)
		if err != nil {
			log.Error("GetDataRun failed", zap.Any("type", t.TaskType), zap.Error(err))
			continue
		}
		t.RoutePolicyDesc = t.RoutePolicy.String()
		t.TaskTypeDesc = t.TaskType.String()
		t.AlarmStatusDesc = t.AlarmStatus.String()
		t.TaskTypeDesc = t.TaskType.String()

		tasks = append(tasks, t)
	}
	return tasks, count, nil
}
