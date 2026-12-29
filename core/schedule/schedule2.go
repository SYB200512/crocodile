package schedule

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"errors"

	"github.com/go-redis/redis"
	"github.com/gorhill/cronexpr"
	"github.com/labulaka521/crocodile/common/errgroup"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/common/utils"
	"github.com/labulaka521/crocodile/core/alarm"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	"github.com/labulaka521/crocodile/core/model"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/schedule/pool"
	"github.com/labulaka521/crocodile/core/schedule/shard"
	"github.com/labulaka521/crocodile/core/schedule/wheel"
	"github.com/labulaka521/crocodile/core/tasktype"
	"github.com/labulaka521/crocodile/core/utils/define"
	"github.com/labulaka521/crocodile/core/utils/resp"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

var (
	// Cron2 schedule loop，任务管理器的全局变量
	Cron2 *cacheSchedule2
)

var (
	// ErrNoGetLog get real log from redis where no data
	ErrNoGetLog = errors.New("no read data from cache")
)

// task running status
// redis key name:
type task2 struct {
	id        string               // taskid
	name      string               // taskname
	cronexpr  string               // cronexpr
	expr      *cronexpr.Expression // parsed cronexpr
	cronsub   time.Duration        // cronexpt sub
	ctxcancel context.CancelFunc   // store cancelfunc could cancel all task by this cancel
	next      Next                 // it save a func Next by route policy
	canrun    bool                 // task status
	gen       uint64               // 时间轮版本号，用于使旧触发事件失效

	sync.RWMutex               // lock
	redis        *redis.Client // redis client
	once         sync.Once     //

	errTaskID   string              // run fail task's id
	errTask     string              // run fail task's id
	errCode     int                 // failed task return code
	errMsg      string              // task run failed errmsg
	errTasktype define.TaskRespType // failed task type
}

// currentGen 判断给定版本号是否为当前任务的版本，用于丢弃旧的触发事件。
func (t *task2) currentGen(g uint64) bool {
	t.RLock()
	defer t.RUnlock()
	return t.gen == g
}

const (
	// task
	taskstatus      string = "status"
	taskresp        string = "resp"
	taskrealtasklog string = "reallog"
)

// getdata:从缓存redis中获取任务运行状态、任务响应、任务全部日志等数据
func (t *task2) getdata(taskruntype define.TaskRespType, realid string, setdata string) (interface{}, error) {
	keyname := fmt.Sprintf("task:%s:%d:%s:%s", t.id, taskruntype, realid, setdata)

	switch setdata {
	case taskstatus:
		// 任务状态
		status, err := t.redis.Get(keyname).Int()
		if err != nil {
			return nil, err
		}
		return define.TaskStatus(status), nil
	case taskresp:
		// 任务数据
		res, err := t.redis.Get(keyname).Bytes()
		var tmptaskresp define.TaskResp
		err = json.Unmarshal(res, &tmptaskresp)
		if err != nil {
			return nil, err
		}
		return tmptaskresp, nil
	case taskrealtasklog:
		// 获取任务的全部日志
		var res []string
		err := t.redis.LRange(keyname, 0, -1).ScanSlice(&res)
		if err != nil {
			return nil, err
		}

		return strings.Join(res, ""), nil
	default:
		return nil, errors.New("unknow setdata")
	}

}

// SetData:设置任务运行状态、任务响应、任务全部日志等数据
// 返回值为error类型，如果设置成功，返回nil，否则返回错误信息
func (t *task2) SetData(tasrunktype define.TaskRespType, realid string,
	value interface{}, setdata string) error {

	return t.setdata(tasrunktype, realid, value, setdata)
}

// setdata:设置任务运行状态、任务响应、任务全部日志等数据
// 返回值为error类型，如果设置成功，返回nil，否则返回错误信息
func (t *task2) setdata(tasrunktype define.TaskRespType, realid string,
	value interface{}, setdata string) error {
	keyname := fmt.Sprintf("task:%s:%d:%s:%s", t.id, tasrunktype, realid, setdata)
	switch setdata {
	case taskstatus:

		// status, ok := value.(int)
		// if !ok {
		// 	log.Error("value not can change int", zap.Any("data", taskstatus))
		// 	return errors.New("value type error")
		// }
		err := t.redis.Set(keyname, int(value.(define.TaskStatus)), 0).Err()
		if err != nil {
			log.Error("t.redis.Set", zap.Error(err))
			return fmt.Errorf("t.redis.Set failed: %w", err)
		}
	case taskresp:
		content, err := json.Marshal(value)
		if err != nil {
			return fmt.Errorf("json.Marshal failed: %w", err)
		}
		err = t.redis.Set(keyname, content, 0).Err()
		if err != nil {
			return fmt.Errorf("t.redis.Set failed: %w", err)
		}
	case taskrealtasklog:
		err := t.redis.RPush(keyname, value).Err()
		if err != nil {
			return fmt.Errorf("t.redis.RPush failed: %w", err)
		}

	default:
		log.Error("unknow setdata", zap.String("setdata", setdata))
		return fmt.Errorf("unknow setdata %s", setdata)
	}
	return nil
}

// GetTaskTreeStatatus return task tree status data
// 获取任务树的状态数据，返回值为 []*define.TaskStatusTree 类型，包含任务树的所有任务的状态信息
// 返回值为error类型，如果查询成功，返回nil，否则返回错误信息
func (t *task2) GetTaskTreeStatatus() ([]*define.TaskStatusTree, bool, error) {
	dependtasks, err := t.gettaskinfos()

	if err != nil {
		return nil, false, fmt.Errorf("t.gettaskinfos failed: %w", err)
	}
	log.Debug("alltaskinfos", zap.Strings("tasks", dependtasks))

	retTasksStatus := define.GetTasksTreeStatus()
	var (
		setStatus bool
		// childset  bool
		// task is run finish
		finish = true
	)
	for _, keyname := range dependtasks {
		// keyname
		// task:masterid:taskruntype:realid
		sp := strings.Split(keyname, ":")
		if len(sp) != 4 {
			log.Error("keyname is not 4", zap.String("keuname", keyname))
			continue
		}
		id := sp[3]
		taskruntype, err := strconv.Atoi(sp[2])
		if err != nil {
			log.Error("strconv.Atoi taskruntype column failed", zap.Error(err))
			continue
		}

		statusres, err := t.getdata(define.TaskRespType(taskruntype), id, taskstatus)
		if err != nil {
			log.Error("t.getdata failed", zap.Error(err))
			continue
		}

		// check task is finish
		if statusres == define.TsRun || statusres == define.TsWait {
			finish = false
		}

		task, exist := Cron2.gettask(id)
		if !exist {
			log.Error("get task failed from cacheSchedule",
				zap.String("taskid", id), zap.Error(err))
			continue
		}
		taskTree := define.TaskStatusTree{
			Name:     task.name,
			ID:       id,
			TaskType: define.TaskRespType(taskruntype),
			Status:   statusres.(define.TaskStatus).String(),
		}
		switch define.TaskRespType(taskruntype) {
		case define.ParentTask:
			// 如果有任务是run或者fail或者取消状态就设置任务的状态为这
			// 否则任务就会相同
			if !setStatus {
				if taskTree.Status == define.TsCancel.String() ||
					taskTree.Status == define.TsRun.String() ||
					taskTree.Status == define.TsFail.String() {
					retTasksStatus[0].Status = taskTree.Status
					setStatus = true
				} else {
					retTasksStatus[0].Status = taskTree.Status
				}
			}

			retTasksStatus[0].Children = append(retTasksStatus[0].Children, &taskTree)
		case define.MasterTask:
			retTasksStatus[1].Status = taskTree.Status
			retTasksStatus[1].ID = taskTree.ID
			retTasksStatus[1].Name = taskTree.Name
			setStatus = false
		case define.ChildTask:
			if !setStatus {
				if taskTree.Status == define.TsCancel.String() ||
					taskTree.Status == define.TsRun.String() ||
					taskTree.Status == define.TsFail.String() {
					retTasksStatus[2].Status = taskTree.Status
					setStatus = true
				} else {
					retTasksStatus[2].Status = taskTree.Status
				}
			}
			retTasksStatus[2].Children = append(retTasksStatus[2].Children, &taskTree)
		default:
			log.Error("unsupport task run type", zap.Any("taskruntype", taskruntype))
		}
	}
	return retTasksStatus, finish, nil
}

// GetTaskRealLog return a channel task real log
// 获取任务的全部日志，返回值为 []byte 类型，包含任务的全部日志
// 返回值为error类型，如果查询成功，返回nil，否则返回错误信息
func (t *task2) GetTaskRealLog(taskruntype define.TaskRespType, realid string, offset int64) ([]byte, error) {
	// 返回一个日志的channel
	// 循环读取记录任务日志的列表然后将日志写到channel中
	// offset 为日志的偏移量每次取日志的offset,offset+1
	// 如果取到了日志就直接返回，如果取出的日志为空并且任务还未运行结束(完成、失败、取消）则返回io.EOF

	keyname := fmt.Sprintf("task:%s:%d:%s:%s", t.id, taskruntype, realid, taskrealtasklog)
	var output []byte
	err := t.redis.LIndex(keyname, offset).Scan(&output)
	if err != nil {
		// 如果不为nil则直接返回错误
		if err != redis.Nil {
			return nil, err
		}
		// 此时未取到新的日志，接下来判断任务的状态
		// 如果任务状态不是运行状态则此次取日志结束，返回io.EOF
		// 获取任务状态
		tsret, tserr := t.getdata(taskruntype, realid, taskstatus)
		if tserr != nil {
			return nil, fmt.Errorf("getdata failed: %w", tserr)
		}

		switch tsret.(define.TaskStatus) {
		case define.TsFinish, define.TsCancel, define.TsFail:
			// 任务已经运行结束，返回结束标志EOF
			return nil, io.EOF
		default:
			return nil, ErrNoGetLog
		}
	}
	return output, nil
}

// cleantaskinfos return task's parent child id
// 清除任务的父子任务信息，包括任务运行状态、任务响应、任务全部日志等
// 返回值为error类型，如果清除成功，返回nil，否则返回错误信息
func (t *task2) cleantaskinfos() {
	log.Debug("start clean old key data", zap.String("task", t.name))
	taskinfos := "task:" + t.id
	var res []string
	// 获取任务的父子任务ID
	err := t.redis.LRange(taskinfos, 0, 1).ScanSlice(&res)
	if err != nil {
		log.Error("t.redis.LRange failed:", zap.Error(err))
		return
	}
	for _, key := range res {
		t.redis.Del(key + ":" + taskrealtasklog)
		t.redis.Del(key + ":" + taskresp)
		t.redis.Del(key + ":" + taskstatus)
	}
	t.redis.Del(taskinfos)
	return
}

// gettaskinfos return task's parent child id
// 获取任务的父子任务信息，返回值为 []string 类型，包含任务的父子任务ID
// 返回值为error类型，如果查询成功，返回nil，否则返回错误信息
func (t *task2) gettaskinfos() ([]string, error) {
	taskinfos := "task:" + t.id
	var res []string
	err := t.redis.LRange(taskinfos, 0, -1).ScanSlice(&res)
	if err != nil {
		return nil, fmt.Errorf("t.redis.LRange failed: %w", err)
	}
	if len(res) == 0 {
		fmt.Println("--------------")
		fmt.Println(t.redis.Keys("task*").Val())
		fmt.Println("--------------")
		return nil, errors.New("get key taskinfos is empty")
	}
	return res, nil
}

// addtaskinfo add task info to taskinfos
// 添加任务的父子任务信息，包括任务运行状态、任务响应、任务全部日志等
// 返回值为error类型，如果添加成功，返回nil，否则返回错误信息
func (t *task2) addtaskinfo(taskruntype define.TaskRespType, realid string) error {
	// 初始化任务状态
	// key格式为task:主任务ID:任务的类型:运行任务ID
	// 主任务ID就是触发此次运行任务的ID
	// 任务类型就是这个任务是父任务、子任务还是主任务
	// 运行任务就是实际运行运行的任务
	// task:masterid:taskruntype:realid

	taskinfos := "task:" + t.id
	keyname := fmt.Sprintf("task:%s:%d:%s", t.id, taskruntype, realid)
	t.once.Do(func() {
		// 清除运行的任务
		err := t.redis.Del(taskinfos).Err()
		if err != nil {
			log.Error("once.Do t.redis.Del failed", zap.Error(err))
		}
	})
	err := t.redis.RPush(taskinfos, keyname).Err()
	if err != nil {
		return fmt.Errorf("t.redis.SAdd failed: %w", err)
	}

	// 初始化任务状态，runtype.realid.taskstatus
	err = t.setdata(taskruntype, realid, define.TsWait, taskstatus)
	if err != nil {
		return fmt.Errorf("t.setdata failed: %w", err)
	}

	// 清空存储日志list
	err = t.resettasklog(taskruntype, realid)
	if err != nil {
		return fmt.Errorf("t.resettasklog failed: %w", err)
	}
	return err
}

// resettasklog delete log list
// 清空任务的全部日志列表
// 返回值为error类型，如果清空成功，返回nil，否则返回错误信息
func (t *task2) resettasklog(tasrunktype define.TaskRespType, realid string) error {
	keyname := fmt.Sprintf("task:%s:%d:%s:%s", t.id, tasrunktype, realid, taskrealtasklog)
	return t.redis.Del(keyname).Err()
}

// getruntaskdata get runningtask info
// 获取当前运行的任务信息，返回值为 *define.RunTask 类型，包含当前运行的任务信息
// 返回值为error类型，如果查询成功，返回nil，否则返回错误信息
func (t *task2) getruntaskdata() (*define.RunTask, error) {
	// task:running
	rtasks := "task:running"

	// task:running:id
	rtask := rtasks + ":" + t.id
	res, err := t.redis.Get(rtask).Bytes()
	if err != nil {
		return nil, fmt.Errorf("t.redis.Get failed: %w", err)
	}
	runtask := define.RunTask{}
	err = json.Unmarshal(res, &runtask)
	if err != nil {
		return nil, fmt.Errorf("json.Unmarshal failed: %w", err)
	}
	return &runtask, nil
}

// savetasklog save running task log
// 保存当前运行的任务日志
// 返回值为error类型，如果保存成功，返回nil，否则返回错误信息
func (t *task2) savetasklog() error {
	runtask, err := t.getruntaskdata()
	if err != nil {
		log.Error("get task info failed", zap.Error(err))
		return fmt.Errorf("t.gettaskinfo failed: %w", err)
	}

	tasklogres := &define.Log{
		Name:        t.name,
		RunByTaskID: t.id,
		StartTime:   runtask.StartTime,
		EndTime:     time.Now().UnixNano() / 1e6,
		Trigger:     runtask.Trigger,
		Triggerstr:  runtask.Trigger.String(),
		ErrCode:     t.errCode,
		ErrMsg:      t.errMsg,
		ErrTasktype: t.errTasktype,
		ErrTaskID:   t.errTaskID,
		ErrTask:     t.errTask,
		TaskResps:   make([]*define.TaskResp, 0),
	}
	tasklogres.TotalRunTime = int(tasklogres.EndTime - tasklogres.StartTime)

	if t.errTaskID == "" {
		tasklogres.Status = 1
	} else {
		tasklogres.Status = -1
	}

	tasks, err := t.gettaskinfos()
	if err != nil {
		log.Error("t.getttaskinfos failed", zap.Error(err))
		return err
	}
	for _, keyname := range tasks {
		//task:masterid:taskruntype:realid

		// taskresp
		// logdata
		// task status

		sp := strings.Split(keyname, ":")
		if len(sp) != 4 {
			log.Error("keyname parse failed", zap.String("failedkeyname", keyname))
			continue
		}
		i, err := strconv.Atoi(sp[2])
		if err != nil {
			log.Error("get taks run type failed", zap.String("keyname", keyname), zap.Error(err))
			continue
		}

		taskresp, err := t.getdata(define.TaskRespType(i), sp[3], taskresp)
		if err != nil {
			log.Error("t.getdata task resp failed", zap.Error(err))
			continue
		}

		taskstatus, err := t.getdata(define.TaskRespType(i), sp[3], taskstatus)
		if err != nil {
			log.Error("t.getdata task status failed", zap.Error(err))
			continue
		}

		tasklog, err := t.getdata(define.TaskRespType(i), sp[3], taskrealtasklog)
		if err != nil {
			log.Error("t.getdata task log failed", zap.Error(err))
			continue
		}

		tr := taskresp.(define.TaskResp)
		tr.LogData = tasklog.(string)

		if taskstatus.(define.TaskStatus) == define.TsWait {
			tr.Status = define.TsCancel.String()
		} else {
			tr.Status = taskstatus.(define.TaskStatus).String()
		}

		tasklogres.TaskResps = append(tasklogres.TaskResps, &tr)
	}

	t.cleantaskinfos()
	go alarm.JudgeNotify(tasklogres)
	go func() {
		err = model.SaveLog(context.Background(), tasklogres)
		if err != nil {
			log.Error("save task log failed", zap.Error(err))
		}
	}()
	return nil
}

// writelog save log
// 保存日志
// 返回值为error类型，如果保存成功，返回nil，否则返回错误信息
func (t *task2) writelog(tasrunktype define.TaskRespType, realid string, value []byte) {
	err := t.setdata(tasrunktype, realid, value, taskrealtasklog)
	if err != nil {
		log.Error("t.setdata failed", zap.Error(err))
	}
}

// writelogt save log with time
// 保存日志，包含时间戳
// 返回值为error类型，如果保存成功，返回nil，否则返回错误信息
func (t *task2) writelogt(tasrunktype define.TaskRespType, realid, tmpl string, args ...interface{}) {
	value := time.Now().Local().Format("2006-01-02 15:04:05: ") + fmt.Sprintf(tmpl, args...) + "\n"
	err := t.setdata(tasrunktype, realid, value, taskrealtasklog)
	if err != nil {
		log.Error("t.setdata failed", zap.Error(err))
	}
}

// getreturncode get task resp code
// 获取任务的响应码，返回值为int类型，包含任务的响应码
// 返回值为error类型，如果查询成功，返回nil，否则返回错误信息
func (t *task2) getreturncode(tasrunktype define.TaskRespType, realid string) (int, error) {
	keyname := fmt.Sprintf("task:%s:%d:%s:%s", t.id, tasrunktype, realid, taskrealtasklog)
	// 返回最右的值取后5位，然后放入
	res, err := t.redis.LIndex(keyname, -1).Bytes()
	if err != nil {
		return tasktype.DefaultExitCode, err
	}

	if len(res) >= 5 {
		codebyte := res[len(res)-5:]
		code, err := strconv.Atoi(strings.TrimSpace(string(codebyte)))
		if err != nil {
			// if err != nil ,it is bug
			log.Error("Change str to int failed", zap.Error(err))
			return tasktype.DefaultExitCode, err
		}
		return code, nil
	}
	// if code run there,this is bug
	log.Error("thia is bug,recv buf is nether than 5, get code failed")
	return tasktype.DefaultExitCode, err
}

// getlock get task lock
// 获取任务的运行锁，返回值为bool类型，包含是否获取到锁
// 返回值为error类型，如果获取成功，返回nil，否则返回错误信息
func (t *task2) getlock(randstr string) (bool, error) {
	log.Debug("start get lock", zap.String("taskid", t.id))
	lockid := "task:runlock:" + t.id
	set, err := t.redis.SetNX(lockid, randstr, t.cronsub).Result()
	if err != nil {
		log.Error("redis.SetNX failed", zap.Error(err))
		return false, err
	}
	if !set {
		log.Warn("can get run lock", zap.String("taskid", t.id))
		return false, nil
	}
	return true, nil
}

// releaselock release task lock
// 释放任务的运行锁
// 返回值为error类型，如果释放成功，返回nil，否则返回错误信息
func (t *task2) releaselock(randid string) {
	log.Debug("start release lock", zap.String("taskid", t.id))
	lockid := "task:runlock:" + t.id
	script := redis.NewScript(`
		if redis.call("get",KEYS[1]) == ARGV[1] then
			return redis.call("del",KEYS[1])
		else
			return 0
		end
	`)
	_, err := script.Run(t.redis, []string{lockid}, randid).Result()
	if err != nil {
		log.Error("run delete script failed", zap.Error(err))
	}
}

// islock check task lock
// 检查任务是否正在运行，返回值为bool类型，包含是否正在运行
// 返回值为error类型，如果查询成功，返回nil，否则返回错误信息
func (t *task2) islock() (bool, error) {
	lockid := "task:runlock:" + t.id
	// 判断任务是否正在运行，如果正在运行就忽略本次运行
	run, err := t.redis.Exists(lockid).Result()
	if err != nil {
		log.Error("redis.Exists failed", zap.String("key", "running:"+t.id), zap.Error(err))
		return false, err
	}
	if run == 0 {
		return false, nil
	}
	return true, nil
}

// firePlanTimeMs 返回本次 Fire 事件对应的计划时间（毫秒）。
// FireEvent.FireTime 表示计划执行的整秒时间，因此必须按秒 *1000 换算，
// 保证与正常触发路径产生完全一致的 auto 幂等键。
func firePlanTimeMs(ev wheel.FireEvent) int64 {
	return ev.FireTime * 1000
}

type executionPathDecision struct {
	useNew bool
	paused bool
	path   string
	reason string
}

// decideTaskExecutionPath 是 P7 灰度路径判定唯一入口：先应用入口暂停闸门，
// 再在显式旧路径开关下按任务是否已有新 Root 固定路径；判定失败 fail-closed。
func decideTaskExecutionPath(ctx context.Context, taskID string) (executionPathDecision, error) {
	if config.CoreConf == nil {
		return executionPathDecision{useNew: true, path: "new", reason: "config_nil"}, nil
	}
	sched := config.CoreConf.Schedule
	if sched.DisableNewExecution {
		return executionPathDecision{paused: true, path: "paused", reason: "disable_new_execution"}, nil
	}
	if !sched.LegacyExecutionPath {
		return executionPathDecision{useNew: true, path: "new", reason: "legacy_off"}, nil
	}
	hasRoots, err := execution.TaskHasExecutionRoots(ctx, taskID)
	if err != nil {
		return executionPathDecision{}, err
	}
	if hasRoots {
		return executionPathDecision{useNew: true, path: "new", reason: "task_history"}, nil
	}
	return executionPathDecision{useNew: false, path: "legacy", reason: "legacy_on"}, nil
}

// StartRun 是兼容入口：非定时触发（手动/重试/补偿/子任务）不携带计划时间。
func (t *task2) StartRun(trigger define.Trigger) {
	t.StartRunAt(trigger, 0)
}

// StartRunAt 按本次触发对应的计划时间启动任务。planTimeMs 仅对 Auto 触发有语义，
// 由调用方（handleFire）从 FireEvent.FireTime 显式传入，不再通过 task2 共享字段传递，
// 避免同一任务连续两次事件同时滞留在执行池队列时互相覆盖计划时间。
func (t *task2) StartRunAt(trigger define.Trigger, planTimeMs int64) {
	decisionCtx, decisionCancel := context.WithTimeout(context.Background(), 10*time.Second)
	decision, err := decideTaskExecutionPath(decisionCtx, t.id)
	decisionCancel()
	if err != nil {
		log.Error("resolve task execution path failed; skip scheduling",
			zap.String("taskid", t.id), zap.Error(err))
		return
	}
	if decision.paused {
		metrics.ExecutionIngressPaused.Inc()
		log.Warn("new execution ingress paused by schedule.disablenewexecution",
			zap.String("taskid", t.id), zap.String("trigger", string(trigger)))
		return
	}
	metrics.ExecutionPathDecision.WithLabelValues(decision.path, decision.reason).Inc()
	if decision.useNew {
		if decision.reason == "task_history" {
			log.Info("task has new execution roots; keep new execution path fixed",
				zap.String("taskid", t.id))
		}
		t.runTaskViaExecution(trigger, "", planTimeMs)
		return
	}
	//lockid：根据任务id生成运行锁的key
	lockid := "task:runlock:" + t.id
	//判断当前任务redis分布式锁是否有锁：即是否正在运行中
	ok, err := t.islock()

	if err != nil {
		log.Error("t.islock failed", zap.Error(err))
		return
	}
	if ok {
		log.Warn("ignore run task,because this task is running", zap.String("taskname", t.name))
		return
	}
	log.Info("start run task", zap.String("taskname", t.name))

	// 生成随机字符串，用于获取锁
	rand.Seed(time.Now().UnixNano())
	randstr := strconv.FormatInt(time.Now().UnixNano()/int64(rand.Int()), 10)

	// 开始抢锁，如果抢到就继续运行任务
	// 为了减少时间差带来获取锁的问题，在获取锁前随机停止0-10毫秒毫秒
	// time.Sleep(time.Microsecond * time.Duration(rand.Int()%100))
	ok, err = t.getlock(randstr)
	if err != nil {
		log.Error("t.getlock failed", zap.Error(err))
		return
	}
	if !ok {
		log.Warn("can not get lock", zap.String("taskname", t.name))
		return
	}

	//延迟释放锁，确保在任务运行完成后释放锁
	defer t.releaselock(randstr)

	//新建一个结构体类型的channel，用于在任务运行完成后关闭续约协程
	stopexpire := make(chan struct{})

	// 启动一个协程 定时给锁续期直到删除锁
	go func() {
		// 启动一个定时器，用于定时给锁续期
		ticker := time.NewTicker(t.cronsub * 3 / 4)
		for {
			select {
			// 如果收到stopexpire通道的信号代表任务运行完成，就关闭定时器并返回
			case <-stopexpire:
				log.Debug("stop expire lock", zap.String("lockid", lockid))
				ticker.Stop()
				return
			case <-ticker.C:
				if t.cronsub >= time.Second {
					t.redis.Expire(lockid, t.cronsub)
				} else {
					t.redis.PExpire(lockid, t.cronsub)
				}

			}
		}
	}()
	// 退出续约，停止续期协程
	defer func() {
		close(stopexpire)
	}()

	ctx, cancel := context.WithCancel(context.Background())
	// save control ctx
	t.ctxcancel = cancel
	defer cancel()
	// 登记为运行中的任务
	runningtask := define.RunTask{
		ID:        t.id,
		Name:      t.name,
		Cronexpr:  t.cronexpr,
		StartTime: time.Now().UnixNano() / 1e6,
		Trigger:   trigger,
	}

	// 保存到运行中的任务列表中
	Cron2.saverunningtask(&runningtask)
	defer func() {
		Cron2.removerunningtask(&runningtask)
	}()

	// 从数据库中查询任务的信息
	task, err := model.GetTaskByID(context.Background(), t.id)
	switch err.(type) {
	case nil:
		goto Next
	case define.ErrNotExist:
		log.Error("task is not exist", zap.String("taskid", t.id))
		return
	default:
		log.Error("model.GetTaskByID failed", zap.String("taskid", t.id), zap.Error(err))
		return
	}
Next:

	// 保存一个任务的父子任务的信息
	// 实时日志 :reallog list
	// 状态 :status set
	// 任务返回数据 :taskresp set
	t.once = sync.Once{}

	// 初始化整个任务树
	pos := 1
	for _, parenttaskid := range task.ParentTaskIds {
		err = t.addtaskinfo(define.ParentTask, parenttaskid)
		if err != nil {
			log.Error("t.addtaskinfo failed", zap.Error(err))
			return
		}
		pos++
	}
	err = t.addtaskinfo(define.MasterTask, t.id)
	if err != nil {
		log.Error("t.addtaskinfo failed", zap.Error(err))
		return
	}
	pos++
	for _, childtaskid := range task.ChildTaskIds {
		err = t.addtaskinfo(define.ChildTask, childtaskid)
		if err != nil {
			log.Error("t.addtaskinfo failed", zap.Error(err))
			return
		}
		pos++
	}

	// 初始化错误任务的信息
	t.errTaskID = ""
	t.errTask = ""
	t.errCode = 0
	t.errMsg = ""
	t.errTasktype = 0

	// 创建一个带取消功能的错误任务组，用于在任务运行完成后取消所有子任务
	g := errgroup.WithCancel(ctx)
	g.GOMAXPROCS(1)
	// parent tasks
	g.Go(func(ctx context.Context) error {
		//运行父任务，参数设置为父任务运行策略，父任务类型，父任务运行人，父任务ID，runMultiTasks方法可以并行运行多个父任务
		return t.runMultiTasks(ctx, task.ParentRunParallel, define.ParentTask, task.ID, task.ParentTaskIds...)
	})
	// master task
	g.Go(func(ctx context.Context) error {
		return t.runTask(ctx, task.ID, define.MasterTask)
	})
	// childs task
	g.Go(func(ctx context.Context) error {
		//运行子任务，参数设置为子任务运行策略，子任务类型，子任务运行人，子任务ID
		return t.runMultiTasks(ctx, task.ChildRunParallel, define.ChildTask, task.ID, task.ChildTaskIds...)
	})

	// 等待所有子任务运行完成
	err = g.Wait()
	if err != nil {
		log.Error("task run failed", zap.String("taskid", t.id), zap.Error(err))
	}

	// 保存任务的日志
	err = t.savetasklog()
	if err != nil {
		log.Error("t.savetasklog failed", zap.Error(err))
	}
}

// run multi tasks
// if hash one task err, will exit all task
// TODO: task run err whether influence  other task
// 运行多个任务
// 返回值为error类型，如果运行成功，返回nil，否则返回错误信息
func (t *task2) runMultiTasks(ctx context.Context, RunParallel bool,
	tasktype define.TaskRespType, runbyid string, taskids ...string) error {
	if len(taskids) == 0 {
		return nil
	}
	//声明最大并发数
	var maxproc int

	//如果并行运行，最大并发数为任务数量
	if RunParallel {
		maxproc = len(taskids)
	} else {
		maxproc = 1
	}
	g := errgroup.WithCancel(ctx)
	g.GOMAXPROCS(maxproc)
	for _, id := range taskids {
		taskid := id
		g.Go(func(ctx context.Context) error {
			return t.runTask(ctx, taskid, tasktype)
		})
	}
	return g.Wait()

}

// runTask start run task,log will store
// 启动任务的运行,该方法属于客户端的方法，通过RPC调用TaskService的RunTask方法，启动任务的运行
// 返回值为error类型，如果启动成功，返回nil，否则返回错误信息
func (t *task2) runTask(ctx context.Context, /*real run task id*/
	id string, taskruntype define.TaskRespType) error {
	var (
		// error
		err error
		// task data
		taskdata *define.GetTask
		realtask *task2
		ok       bool

		tdata []byte
		conn  *grpc.ClientConn
		// recv grpc stream
		taskrespstream pb.Task_RunTaskClient
		// grpc client
		taskclient pb.TaskClient
		taskreq    *pb.TaskReq
		// recv grpc stream
		pbtaskresp *pb.TaskResp

		ctxcancel context.CancelFunc
		taskctx   context.Context
		output    []byte

		taskrespcode = tasktype.DefaultExitCode
	)
	// TODO 故障转移

	// set task is running
	t.setdata(taskruntype, id, define.TsRun, taskstatus)

	//先设置query context，超时时间为10秒
	queryctx, querycancel := context.WithTimeout(ctx,
		config.CoreConf.Server.DB.MaxQueryTime.Duration)
	defer querycancel()

	//从数据库中获取任务信息:具体执行什么任务
	taskdata, err = model.GetTaskByID(queryctx, id)
	if err != nil {
		log.Error("model.GetTaskByID failed", zap.String("taskid", id),
			zap.Error(err))
		t.writelogt(taskruntype, id, "Get %s Task id %s from db failed: %v",
			taskruntype.String(), id, err)
		goto Check
	}
	//从缓存中获取任务信息:任务该如何运行
	realtask, ok = Cron2.gettask(id)
	if !ok {
		log.Error("can not get task", zap.String("taskid", id))
		t.writelogt(taskruntype, id, "Get %s Task id %s from cacheSchedule failed: %v",
			taskruntype.String(), id, err)
		goto Check
	}

	//尝试获取RPC连接
	conn, err = tryGetRCCConn(ctx, realtask.next)
	if err != nil {
		log.Error("tryGetRpcConn failed", zap.String("hostgroup", taskdata.HostGroup), zap.Error(err))
		t.writelogt(taskruntype, id, "Get Rpc Conn Failed From Hostgroup %s[%s] Err: %v",
			taskdata.HostGroup, taskdata.HostGroupID, err)
		goto Check
	}
	// defer conn.Close()

	//把任务准备运行在哪个Worker上记录在日志中
	t.writelogt(taskruntype, id, "start run task %s[%s] on host %s", taskdata.Name, taskdata.ID, conn.Target())
	//将任务内容转换为JSON格式
	tdata, err = json.Marshal(taskdata.TaskData)
	if err != nil {
		log.Error("json.Marshal", zap.Error(err))
		t.writelogt(taskruntype, id, "task %s json.Marshal value:%+v failed :%+v", taskdata.Name, taskdata.TaskData, err)
		goto Check
	}

	// task run data
	taskreq = &pb.TaskReq{
		TaskId:   id,
		TaskType: int32(taskdata.TaskType),
		TaskData: tdata,
	}

	// taskctx only use RunTask
	if taskdata.Timeout > 0 {
		taskctx, ctxcancel = context.WithTimeout(ctx, time.Second*time.Duration(taskdata.Timeout))
	} else {
		taskctx, ctxcancel = context.WithCancel(ctx)
	}
	defer ctxcancel()

	//创建gRPC客户端
	taskclient = pb.NewTaskClient(conn)

	//调用gRPC客户端的RunTask方法，运行任务
	taskrespstream, err = taskclient.RunTask(taskctx, taskreq)
	if err != nil {
		log.Error("Run task failed", zap.Error(err))
		t.writelogt(taskruntype, id, "Run Task %s[%s] TaskData [%v] failed:%v", taskdata.Name, id, taskreq, err)
		goto Check
	}

	t.writelogt(taskruntype, id, "task %s[%s]  output----------------", taskdata.Name, id)
	//循环接收Worker返回的任务结果
	for {
		// 接收Worker返回的任务结果
		pbtaskresp, err = taskrespstream.Recv()
		//如果接收失败，判断是否是EOF错误
		if err != nil {
			if err == io.EOF {
				err = nil
				// 获取返回码
				taskrespcode, err = t.getreturncode(taskruntype, id)
				goto Check
			}
			log.Error("recv task stream failed", zap.Error(err))
			err = DealRPCErr(err)
			if err.Error() == resp.GetMsgErr(resp.ErrRPCUnavailable).Error() {
				// worker host is down,so we need run this fail task again
				log.Error("worker host is down, run task again", zap.String("taskid", id))
				t.writelogt(taskruntype, id, "worker host %s is down,so run task %s again", conn.Target(), taskdata.Name)
				//如果是resp.ErrRPCUnavailable类型错误，重新运行任务
				return t.runTask(ctx, id, taskruntype)
			}
			t.writelogt(taskruntype, id, "Task %s[%s] Run Fail: %v", taskdata.Name, id, err.Error())
			// Alarm
			log.Error("recv failed", zap.Error(err))
			// err = resp.GetMsgErr(taskrespcode)
			goto Check
		}
		//每收到一段数据，就记录在日志中并拼接起来，形成完整的输出结果
		t.writelog(taskruntype, id, pbtaskresp.GetResp())
		output = append(output, pbtaskresp.GetResp()...)
	}
Check:

	// 构建任务响应结果
	tmptaskresp := define.TaskResp{
		TaskID:   id,
		Task:     realtask.name,
		Code:     taskrespcode,
		TaskType: taskruntype,
	}
	//如果连接成功，记录运行主机
	if conn != nil {
		// if conn worker failed,can not get worker host
		tmptaskresp.RunHost = conn.Target()
	}
	//设置任务执行结果
	t.setdata(taskruntype, id, tmptaskresp, taskresp)
	// 处理错误需要加锁
	// 如果有一个任务失败就取消其他的任务

	t.Lock()
	defer t.Unlock()
	//任务失败，且不是第一个失败的任务，就取消其他的任务
	//如果第一个失败的任务，就记录错误信息，
	if err != nil && t.errTaskID != "" {
		select {
		case <-ctx.Done():
			log.Error("task is cancel", zap.String("task", realtask.name))
			t.writelogt(taskruntype, id, "task %s[%s] is canceled", realtask.name, id)
			t.setdata(taskruntype, id, define.TsCancel, taskstatus)
			return nil
		default:
		}
	}
	var alarmerr error
	// if a task fail other task will return context.Canceled,but it can not alarm
	// because the first err task always alarm,so other task do not alarm
	// and the first err task's errmsg will save tasking

	// check task resp code and resp content//判断任务响应码和内容是否符合预期
	judgeres := func() error {
		if err != nil {
			return err
		}
		if taskdata.ExpectCode != taskrespcode {
			return fmt.Errorf("%s task %s[%s] resp code is %d,want resp code %d", taskruntype.String(), id, taskdata.Name, taskrespcode, taskdata.ExpectCode)
		}
		if taskdata.ExpectContent != "" {
			if !strings.Contains(string(output), taskdata.ExpectContent) {
				return fmt.Errorf("%s task %s[%s] resp context not contains expect content: %s", taskruntype.String(), id, taskdata.Name, taskdata.ExpectContent)
			}
		}
		return nil
	}
	//alarmerr是判断任务响应码和内容是否符合预期的结果，如果符合预期，返回nil，否则返回错误信息
	alarmerr = judgeres()

	if alarmerr != nil {
		// 第一个失败的任务会运行到此处
		log.Error("task run fail", zap.String("task", realtask.name), zap.Error(err))
		if t.errTaskID == "" {
			// runbytask.status = -1
			t.errTaskID = id
			t.errTask = realtask.name
			t.errCode = taskrespcode
			t.errMsg = alarmerr.Error()
			t.errTasktype = taskruntype
			t.setdata(taskruntype, id, define.TsFail, taskstatus)
		}
	} else {
		log.Debug("task run success", zap.String("task", realtask.name))
		t.setdata(taskruntype, id, define.TsFinish, taskstatus)
		// 如有任务失败，那么还未运行的任务可以标记为取消
	}
	return alarmerr
}

// cacheSchedule2 缓存调度器，用于缓存任务状态和执行任务。
type cacheSchedule2 struct {
	sync.RWMutex
	redis    *redis.Client
	ts       map[string]*task2
	tw       *wheel.Wheel
	pool     *pool.Pool
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	// sharder 逻辑分片器，nil 表示未启用分片（单节点/不分片模式，加载全部任务）。
	// 构造完成后不可变，可安全并发读取。
	sharder *shard.Sharder
	// nodeID 当前 Master 节点 ID（用于日志）。
	nodeID string

	// runFunc 执行触发事件的函数，默认调用 task.StartRun；测试可注入。
	runFunc func(t *task2, trigger define.Trigger)

	// newExecutor 构造执行器，默认 NewMasterExecutor；测试可注入以复用真实
	// 执行状态机而不依赖外部 Worker 进程。
	newExecutor func() *MasterExecutor

	// misfireRunFunc 补跑执行入口，默认走 RunAutoRoot；测试可注入。
	misfireRunFunc func(ctx context.Context, taskID string, planTimeMs int64) (*execution.RootExecution, error)

	// mf 停机恢复（Misfire）补跑引擎；未启用时为 nil。
	mf *misfireEngine

	// own etcd 模式下的分片所有权管理器；nil 表示静态模式。
	own *ownershipManager
}

// newMasterExecutor 返回执行器实例，未注入时使用生产默认实现。
func (s *cacheSchedule2) newMasterExecutor() *MasterExecutor {
	if s != nil && s.newExecutor != nil {
		return s.newExecutor()
	}
	return NewMasterExecutor()
}

// stopAllTasksForShutdown 在 Shutdown 前安全地删除所有缓存任务并取消其运行上下文。
func (s *cacheSchedule2) stopAllTasksForShutdown() {
	s.Lock()
	ids := make([]string, 0, len(s.ts))
	for id := range s.ts {
		ids = append(ids, id)
	}
	s.Unlock()
	for _, id := range ids {
		s.deletetask(id)
	}
}

// isOwnedShard 判断 taskID 对应的逻辑 Shard 是否由当前 Master 负责。
// 未启用分片（sharder 为 nil）时返回 true，表示加载全部任务。
func (s *cacheSchedule2) isOwnedShard(taskID string) bool {
	if s.own != nil {
		return s.own.isOwnedShard(taskID)
	}
	if s.sharder == nil {
		return true
	}
	return s.sharder.IsOwnedShard(s.sharder.ShardOf(taskID))
}

// Init2 start run already exists task from db
// 初始化任务缓存，从数据库中获取已存在的任务
// 返回值为error类型，如果初始化成功，返回nil，否则返回错误信息
func Init2() error {
	//查看是否开启了etcd模式，开启则需要校验etcd配置是否正确
	if config.CoreConf.Schedule.Etcd.Enable {
		if err := validateEtcdConfig(); err != nil {
			log.Error("invalid etcd config", zap.Error(err))
			return err
		}
	}
	// 连接redis数据库，用于存储任务状态
	client := redis.NewClient(&redis.Options{
		Addr:     config.CoreConf.Server.Redis.Addr,
		Password: config.CoreConf.Server.Redis.PassWord,
	})
	// 测试连接是否成功
	err := client.Ping().Err()
	if err != nil {
		log.Error("connect redis failed", zap.String("addr", config.CoreConf.Server.Redis.Addr))
		return err
	}

	//初始化逻辑分片器,用于任务分片，将任务分片到不同的节点上
	var sharder *shard.Sharder
	if !config.CoreConf.Schedule.Etcd.Enable {
		// 初始化逻辑分片器：根据静态节点配置建立 Master 一致性哈希环。
		// 未配置 nodeid（且无节点列表）时返回 nil，表示单节点/不分片模式。
		var serr error
		//建立逻辑分片器，将任务分片到不同的节点上
		//根据任务ID计算任务所属的分片，然后根据分片所属的节点，将任务分片到不同的节点上
		sharder, serr = buildSharder()
		if serr != nil {
			log.Error("build sharder failed", zap.Error(serr))
			return serr
		}
	}

	//任务调度器，用于管理任务状态转换生命周期的缓存和执行，其实就是一个map，key为任务ID，value为任务结构体
	Cron2 = &cacheSchedule2{
		ts:      make(map[string]*task2),
		redis:   client,
		tw:      wheel.New(scheduleFireChanSize()),                              //时间轮，用于触发任务运行
		pool:    pool.New(scheduleWorkerNum(), scheduleFireChanSize()),          //任务执行池
		stopCh:  make(chan struct{}),                                            //停止通道，用于停止任务执行池和时间轮
		sharder: sharder,                                                        //逻辑分片器，用于任务分片
		nodeID:  config.CoreConf.Schedule.NodeID,                                //当前节点ID
		runFunc: func(t *task2, trigger define.Trigger) { t.StartRun(trigger) }, //执行触发事件的函数，默认调用 task.StartRun；测试可注入
	}
	//设置任务执行池的panic处理函数，用于处理任务执行池中的panic异常
	Cron2.pool.SetPanicHandler(func(r interface{}) {
		log.Error("schedule pool worker panic", zap.Any("panic", r))
	})
	//设置时间轮的跳转处理函数，用于处理时间轮的跳转异常
	Cron2.tw.SetClockJumpHandler(func(steps int64) {
		log.Warn("schedule clock jump forward", zap.Int64("steps", steps))
	})
	// 时间轮触发延迟观测：计划整秒 → 实际写入触发通道（不含通道积压与执行排队）。
	Cron2.tw.SetEmitObserver(func(_ wheel.FireEvent, lag time.Duration) {
		metrics.ScheduleTriggerLag.Observe(lag.Seconds())
	})
	// 启动内部执行池、时间轮和触发事件消费协程
	Cron2.pool.Start()
	//启动时间轮，用于触发任务运行
	Cron2.tw.Start()

	// 设置查询超时时间的上下文，用于查询数据库时的超时时间
	ctx, cancel := context.WithTimeout(context.Background(),
		config.CoreConf.Server.DB.MaxQueryTime.Duration)
	defer cancel()
	//model查询系统是否安装，如果没有安装，直接返回
	isinstalll, err := model.QueryIsInstall(ctx)
	if err != nil {
		log.Error("model.QueryIsInstall failed", zap.Error(err))
		return fmt.Errorf("model.QueryIsInstall failed: %w", err)
	}
	if !isinstalll {
		log.Debug("Crocodile is Not Install")
		return nil
	}
	//如果开启了etcd模式，进行一系列操作，初始化etcd模式
	if config.CoreConf.Schedule.Etcd.Enable {
		//切换到etcd动态成员，每个shard独立选主,epoch版本隔离，并讲构造的所有权管理器挂载到Cron2.own中
		if err := Cron2.startEtcdMode(); err != nil {
			log.Error("start etcd mode failed", zap.Error(err))
			return err
		}
		//Add
		Cron2.wg.Add(1)
		//启动Fire消费协程，用于消费任务触发事件
		go Cron2.consumeFire()
		// 停机恢复补跑：在 Fire 消费协程之后启动，避免与正常调度争抢初始化。
		Cron2.startMisfireRecovery()
		return nil
	}
	Cron2.wg.Add(1)
	go Cron2.consumeFire()
	//从数据库中获取已存在的任务
	eps, _, err := model.GetTasks(ctx, 0, 0, "", "", "")
	if err != nil {
		log.Error("GetTasks failed", zap.Error(err))
		return err
	}
	log.Debug("start init task", zap.Int("task", len(eps)))
	loaded := 0
	for _, t := range eps {
		// 只加载当前 Master 负责的 Shard 中的任务，其余任务由对应 Master 加载。
		if !Cron2.isOwnedShard(t.ID) {
			continue
		}
		// 添加任务到任务缓存
		Cron2.addtask(t.ID, t.Name, t.Cronexpr, GetRoutePolicy(t.HostGroupID, t.RoutePolicy), t.Run)
		loaded++
	}

	//异步接收事件，用于更新任务状态
	go RecvEvent()
	// 停机恢复补跑：全部任务加载完成后启动，启动延迟之后再开始扫描。
	Cron2.startMisfireRecovery()
	log.Info("init task success", zap.Int("Total", len(eps)), zap.Int("Owned", loaded), zap.String("nodeID", Cron2.nodeID))
	return nil
}

// buildSharder 根据调度配置构建分片器。
func buildSharder() (*shard.Sharder, error) {
	cfg := config.CoreConf.Schedule
	//根据配置创建分片器，需要配置节点ID、节点列表、分片数量、虚拟节点数量
	//分片数量：每个节点负责的分片数量
	//虚拟节点数量：每个节点负责的虚拟节点数量
	return newSharderFromConfig(cfg.NodeID, cfg.Nodes, cfg.ShardCount, cfg.NodeVirtuals)
}

// newSharderFromConfig 根据分片参数构建分片器。
// 仅当 nodeID 与 nodes 均为空时返回 nil（单节点/不分片兼容模式，加载全部任务）；
// 其余情况一律走 NewSharder 严格校验，配置错误返回 error，绝不静默退化为 nil。
func newSharderFromConfig(nodeID string, nodes []string, shardCount, nodeVirtuals int) (*shard.Sharder, error) {
	//如果节点ID和节点列表都为空，返回nil，表示单节点/不分片兼容模式，加载全部任务
	if nodeID == "" && len(nodes) == 0 {
		return nil, nil
	}
	//NewSharder 创建分片器，参数为Config结构体，
	return shard.NewSharder(shard.Config{
		NodeID:       nodeID,
		Nodes:        nodes,
		ShardCount:   shardCount,
		NodeVirtuals: nodeVirtuals,
	})
}

// Add task to schedule
// 添加任务到任务缓存
// 参数为任务ID、任务名称、任务表达式、任务路由策略、是否可以运行
// 返回值为error类型，如果添加成功，返回nil，否则返回错误信息
func (s *cacheSchedule2) addtask(taskid, taskname string, cronExpr string, next Next, canrun bool) {
	log.Debug("start add task", zap.String("taskid", taskid), zap.String("taskname", taskname))

	expr, err := cronexpr.Parse(cronExpr)
	if err != nil {
		log.Error("cronexpr parse failed", zap.String("taskid", taskid), zap.Error(err))
		return
	}

	// 如果任务已存在，从时间轮移除并取消旧任务（旧触发事件因 gen 变化而失效）
	if oldtask, exist := s.gettask(taskid); exist {
		if s.tw != nil {
			s.tw.Remove(taskid)
		}
		if oldtask.ctxcancel != nil {
			oldtask.ctxcancel()
		}
	}

	t := &task2{
		id:       taskid,
		name:     taskname,
		cronexpr: cronExpr,
		expr:     expr,
		next:     next,
		canrun:   canrun,
		redis:    s.redis,
	}

	// 计算锁续约时间（与原 runSchedule 一致）
	last := time.Now()
	t.cronsub = expr.Next(last).Sub(last) / 4
	if t.cronsub > 30*time.Second {
		t.cronsub = 30 * time.Second
	}

	s.Lock()
	s.ts[taskid] = t
	s.Unlock()

	// 计算下一次触发时间并加入时间轮
	s.schedule(t)
}

// Del schedule task
// if delete taskid,this taskid must be remove from other task's child or parent
// 删除任务缓存中的任务
// 参数为任务ID
// 返回值为error类型，如果删除成功，返回nil，否则返回错误信息
func (s *cacheSchedule2) deletetask(taskid string) {
	log.Info("start delete task", zap.String("taskid", taskid))

	task, exist := s.gettask(taskid)
	if !exist {
		return
	}
	log.Debug("start clean ", zap.String("id", taskid))
	s.Lock()
	delete(s.ts, taskid)
	s.Unlock()
	if s.tw != nil {
		s.tw.Remove(taskid)
	}
	if task.ctxcancel != nil {
		task.ctxcancel()
	}
}

// killTask will stop running task
// 终止任务的运行
// 参数为任务ID
// 返回值为error类型，如果终止成功，返回nil，否则返回错误信息
func (s *cacheSchedule2) killtask(taskid string) {
	task, exist := s.gettask(taskid)
	if !exist {
		log.Warn("stoptask failed,task is not exist", zap.String("taskid", taskid))
		return
	}
	if task.ctxcancel != nil {
		task.ctxcancel()
	}
}

// schedule 计算任务下一次 cron 触发时间并加入时间轮，同时更新任务的版本号。
func (s *cacheSchedule2) schedule(t *task2) {
	if t.expr == nil || s.tw == nil {
		return
	}
	next := t.expr.Next(time.Now())
	var g uint64
	if s.own != nil {
		g = s.tw.AddWithEpoch(t.id, next, s.own.currentEpochForTask(t.id))
	} else {
		g = s.tw.Add(t.id, next)
	}
	t.Lock()
	t.gen = g
	t.Unlock()
}

// consumeFire 消费时间轮触发事件：重排下一次调度并提交内部执行池。
func (s *cacheSchedule2) consumeFire() {
	defer s.wg.Done()
	for {
		select {
		case ev := <-s.tw.Fire():
			s.dispatchFire(ev)
		case <-s.stopCh:
			// 排空已产生的事件后退出
			s.drainFireEvents()
			return
		}
	}
}

func (s *cacheSchedule2) dispatchFire(ev wheel.FireEvent) {
	if s.own != nil {
		s.own.postFire(ev)
		return
	}
	s.handleFire(ev)
}

// drainFireEvents 排空 Fire Channel 中已产生但尚未处理的事件。
func (s *cacheSchedule2) drainFireEvents() {
	for {
		select {
		case ev := <-s.tw.Fire():
			s.dispatchFire(ev)
		default:
			return
		}
	}
}

// handleFire 处理到期事件：校验版本 → 先重排下一次触发 → 再阻塞提交本次执行。
//
// 计划时间 planTimeMs 由本次 FireEvent 显式换算后捕获进执行闭包，不再写入
// task2 共享字段：同一任务的两次事件可能同时滞留在执行池队列中，共享字段会
// 被后一次覆盖，导致前一次拿到错误的计划时间（或退化为 startMs），
// 进而使 auto 幂等键与 cron 计划时刻不一致。
func (s *cacheSchedule2) handleFire(ev wheel.FireEvent) {
	dispatchStart := time.Now()
	fireTime := time.Unix(ev.FireTime, 0)
	if s.own != nil && !s.own.fireValid(ev) {
		log.Debug("fire event rejected by ownership check", zap.String("taskid", ev.ID), zap.Uint64("epoch", ev.Epoch))
		return
	}
	t, exist := s.gettask(ev.ID)
	if !exist {
		log.Debug("fire task not exist, maybe deleted", zap.String("taskid", ev.ID))
		return
	}
	// 校验 Generation，旧版本事件失效
	if !t.currentGen(ev.Gen) {
		log.Debug("stale fire event, ignore", zap.String("taskid", ev.ID), zap.Uint64("gen", ev.Gen))
		return
	}
	// 先安排下一次 cron 触发，避免队列积压导致下一次 cron 时间计算延迟
	s.schedule(t)

	if !t.canrun {
		log.Warn("task is stop run by auto schedule", zap.String("taskname", t.name), zap.String("taskid", t.id))
		return
	}
	if s.pool == nil {
		log.Error("schedule pool is nil", zap.String("taskid", ev.ID))
		return
	}
	planTimeMs := firePlanTimeMs(ev)
	// 阻塞提交，保证本次到期任务不因队列满而静默丢失
	s.pool.Submit(func() {
		start := time.Now()
		metrics.ScheduleWorkerQueueWait.Observe(start.Sub(dispatchStart).Seconds())
		metrics.ScheduleE2ELag.Observe(start.Sub(fireTime).Seconds())
		if s.runFunc != nil {
			s.runFunc(t, define.Auto)
		} else {
			t.StartRunAt(define.Auto, planTimeMs)
		}
	})
	metrics.ScheduleDispatchWait.Observe(time.Since(dispatchStart).Seconds())
}

// Shutdown 停止调度核心：先停止时间轮产生新事件，再排空 Fire Channel，
// 最后停止 Worker Pool 并排空已接收任务。可重复调用（幂等）。
func (s *cacheSchedule2) Shutdown() {
	s.stopOnce.Do(func() {
		// 先停止补跑引擎（取消在途补跑并等待 Worker 退出），避免停机期间继续创建 Root。
		s.stopMisfireRecovery()
		if s.own != nil {
			s.own.shutdown()
		}
		if s.tw != nil {
			s.tw.Stop()
		}
		if s.stopCh != nil {
			close(s.stopCh)
		}
		s.wg.Wait()
		if s.pool != nil {
			s.pool.Stop()
		}
	})
}

// scheduleFireChanSize 返回时间轮触发通道容量，未配置时取默认值。
func scheduleFireChanSize() int {
	if config.CoreConf.Schedule.WheelFireChanSize <= 0 {
		return 1024
	}
	return config.CoreConf.Schedule.WheelFireChanSize
}

// scheduleWorkerNum 返回内部执行池 worker 数量，未配置时取默认值。
func scheduleWorkerNum() int {
	if config.CoreConf.Schedule.WorkerNum <= 0 {
		return 100
	}
	return config.CoreConf.Schedule.WorkerNum
}

// GetRunningTask return running task
// 返回运行中的任务
// 返回值为define.RunTask类型的切片，包含所有运行中的任务
func (s *cacheSchedule2) GetRunningTask() ([]*define.RunTask, error) {
	// task:running
	rtasks := "task:running"
	var rtkeys []string
	err := s.redis.SMembers(rtasks).ScanSlice(&rtkeys)
	if err != nil {
		return nil, err
	}
	var runtasks = runningTask{}
	for _, runningtaskkey := range rtkeys {
		var runtask define.RunTask
		var res []byte
		err = s.redis.Get(runningtaskkey).Scan(&res)
		if err != nil {
			log.Error("Scan runtask failed", zap.Error(err))
			continue
		}
		err = json.Unmarshal(res, &runtask)
		if err != nil {
			log.Error("json.Unmarshal runtask failed", zap.Error(err))
			continue
		}

		runtask.StartTimeStr = utils.UnixToStr(runtask.StartTime / 1e3)
		runtask.RunTime = int(time.Now().UnixNano()/1e6 - runtask.StartTime)
		runtask.TriggerStr = runtask.Trigger.String()

		ok, err := s.IsRunning(runtask.ID)
		if err != nil {
			log.Error("s.IsRunning failed", zap.Error(err))
			if strings.HasPrefix(err.Error(), "can not get taskid") {
				// removerunningtask未执行，调度节点挂掉，所以就一直保留
				// 如果到这里就直接删掉
				Cron2.removerunningtask(&define.RunTask{ID: runtask.ID})

			}
			continue
		}
		if !ok {
			// log.Warn("task lock is not exists", zap.String("taskname", runtask.Name))
			continue
		}
		runtasks = append(runtasks, &runtask)
	}
	sort.Sort(runtasks)
	return runtasks, nil
}

// IsRunning check task lock
// 检查任务是否正在运行
// 参数为任务ID
// 返回值为bool类型，如果任务正在运行，返回true，否则返回false
// 返回值为error类型，如果检查失败，返回错误信息
func (s *cacheSchedule2) IsRunning(taskid string) (bool, error) {
	t, ok := s.gettask(taskid)
	if !ok {
		return false, fmt.Errorf("can not get taskid %s", taskid)
	}
	return t.islock()
}

// saverunningtask save running task
// 保存运行中的任务到缓存
// 参数为运行中的任务
// 返回值为error类型，如果保存成功，返回nil，否则返回错误信息
func (s *cacheSchedule2) saverunningtask(runningtask *define.RunTask) error {
	// 首先存储到运行中任务集合，然后再保存运行的数据

	// task:running
	rtasks := "task:running"

	// task:running:id
	rtask := rtasks + ":" + runningtask.ID

	res, err := json.Marshal(runningtask)
	if err != nil {
		return fmt.Errorf("json.Marshal failed: %w", err)
	}

	pipeline := s.redis.Pipeline()
	err = pipeline.SAdd(rtasks, rtask).Err()
	if err != nil {
		return fmt.Errorf("pipeline.SAdd failed: %w", err)
	}
	err = pipeline.Set(rtask, res, 0).Err()
	if err != nil {
		return fmt.Errorf("pipeline.Set failed: %w", err)
	}
	_, err = pipeline.Exec()
	if err != nil {
		return fmt.Errorf("pipeline.Exec failed: %w", err)
	}
	return nil
}

// removerunningtask remove running task
// 从缓存中删除运行中的任务
// 参数为运行中的任务
// 返回值为error类型，如果删除成功，返回nil，否则返回错误信息
func (s *cacheSchedule2) removerunningtask(runningtask *define.RunTask) error {
	// task:running
	rtasks := "task:running"

	// task:running:id
	rtask := rtasks + ":" + runningtask.ID

	pipeline := s.redis.Pipeline()
	err := pipeline.SRem(rtasks, rtask).Err()
	if err != nil {
		return fmt.Errorf("pipeline.SRem failed: %w", err)
	}
	err = pipeline.Del(rtask).Err()
	if err != nil {
		return fmt.Errorf("pipeline.Del failed: %w", err)
	}
	_, err = pipeline.Exec()
	if err != nil {
		return fmt.Errorf("pipeline.SAdd failed: %w", err)
	}
	return nil
}

// GetTask return task2
// 返回任务2
// 参数为任务ID
// 返回值为*task2类型的指针，指向任务2
// 返回值为bool类型，如果任务存在，返回true，否则返回false
func (s *cacheSchedule2) GetTask(taskid string) (*task2, bool) {
	return s.gettask(taskid)
}

// gettask get task2
// 获取任务2
// 参数为任务ID
// 返回值为*task2类型的指针，指向任务2
// 返回值为bool类型，如果任务存在，返回true，否则返回false
func (s *cacheSchedule2) gettask(taskid string) (*task2, bool) {
	s.RLock()
	t, ok := s.ts[taskid]
	s.RUnlock()
	return t, ok
}

// PubTaskEvent publish task event
// 发布任务事件
// 参数为事件数据
// 返回值为error类型，如果发布成功，返回nil，否则返回错误信息
func (s *cacheSchedule2) PubTaskEvent(eventdata []byte) {
	s.redis.Publish(pubsubChannel, eventdata)
}
