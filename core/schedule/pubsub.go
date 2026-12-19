package schedule

import (
	"context"
	"encoding/json"

	"github.com/labulaka521/crocodile/core/utils/define"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/model"
	"go.uber.org/zap"
)

// TaskEvent task event
type TaskEvent uint8

const (
	// AddEvent recv add event
	AddEvent TaskEvent = iota + 1
	// ChangeEvent recv delete task
	ChangeEvent
	// DeleteEvent recv delete task
	DeleteEvent
	// RunEvent run a task
	RunEvent
	// KillEvent recv stop task
	KillEvent
)

const (
	pubsubChannel = "task.event"
)

// EventData sub data from redis
// 应用于调度节点集群，当添加任务、删除修改任务、终止任务时，
// 所有的集群调度节点都会接收到信息，然后进行相应的修改操作
type EventData struct {
	TaskID string    // task id
	TE     TaskEvent // task event: add change delete stop task
}

// RecvEvent recv task event
// 用于订阅任务事件，当有任务事件发生时，会调用 dealEvent 处理。
func RecvEvent() {
	// 订阅任务事件通道
	sub := Cron2.redis.Subscribe(pubsubChannel)
	for msg := range sub.Channel() {
		log.Debug("recv event", zap.String("data", msg.Payload))
		// etcd 模式下只接收、解析并转发给 Ownership Manager，不直接修改任何状态。
		if Cron2.own != nil {
			var subdata EventData
			if err := json.Unmarshal([]byte(msg.Payload), &subdata); err != nil {
				log.Error("json.Unmarshal event data failed", zap.Error(err))
				continue
			}
			Cron2.own.postPubSub(subdata)
			continue
		}
		// 静态模式保持第三阶段行为（异步处理）。
		go dealEvent([]byte(msg.Payload))
	}
}

// dealEvent deal task event
// 处理任务事件，根据事件类型进行相应的操作。
// 事件类型包括：
//   - AddEvent：添加任务
//   - ChangeEvent：修改任务
//   - DeleteEvent：删除任务
//   - RunEvent：执行任务
//   - KillEvent：终止任务
func dealEvent(data []byte) {
	var subdata EventData
	err := json.Unmarshal(data, &subdata)
	if err != nil {
		log.Error("json.Unmarshal event data failed", zap.Error(err))
		return
	}
	dealEventParsed(subdata)
}

func dealEventParsed(subdata EventData) {
	switch subdata.TE {
	case AddEvent:
		fallthrough
	case ChangeEvent:
		// 只处理当前 Master 负责的 Shard 中的任务事件，其余忽略。
		// 统一使用 subdata.TaskID 做归属判断，与 Delete/Run/Kill 事件保持一致，
		// 避免非归属事件触发多余的数据库查询。
		if !Cron2.isOwnedShard(subdata.TaskID) {
			log.Debug("ignore task event, shard not owned", zap.String("taskid", subdata.TaskID), zap.String("nodeID", Cron2.nodeID))
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), config.CoreConf.Server.DB.MaxQueryTime.Duration)
		defer cancel()
		task, err := model.GetTaskByID(ctx, subdata.TaskID)
		if err != nil {
			log.Error("model.GetTaskByID failed", zap.Error(err))
			return
		}
		Cron2.addtask(task.ID, task.Name, task.Cronexpr, GetRoutePolicy(task.HostGroupID, task.RoutePolicy), task.Run)
	case DeleteEvent:
		// 只处理当前 Master 负责的 Shard 中的任务删除事件。
		if !Cron2.isOwnedShard(subdata.TaskID) {
			log.Debug("ignore delete event, shard not owned", zap.String("taskid", subdata.TaskID), zap.String("nodeID", Cron2.nodeID))
			return
		}
		Cron2.deletetask(subdata.TaskID)
	case RunEvent:
		// 只处理当前 Master 负责的 Shard 中的任务运行事件。
		if !Cron2.isOwnedShard(subdata.TaskID) {
			log.Debug("ignore run event, shard not owned", zap.String("taskid", subdata.TaskID), zap.String("nodeID", Cron2.nodeID))
			return
		}
		task, ok := Cron2.GetTask(subdata.TaskID)
		if !ok {
			log.Error("Can not get Task", zap.String("taskid", subdata.TaskID))
			return
		}
		go task.StartRun(define.Manual)
	case KillEvent:
		// 只处理当前 Master 负责的 Shard 中的任务终止事件。
		if !Cron2.isOwnedShard(subdata.TaskID) {
			log.Debug("ignore kill event, shard not owned", zap.String("taskid", subdata.TaskID), zap.String("nodeID", Cron2.nodeID))
			return
		}
		Cron2.killtask(subdata.TaskID)
	default:
		log.Warn("unsupport task event", zap.Any("data", subdata))
	}
}
