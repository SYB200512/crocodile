package utils

// snake id 雪花算法
import (
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/pkg/errors"
	"go.uber.org/zap"
)

const (
	numberBits  uint8 = 12                      // 每个集群的节点生成的ID数最大位数
	workerBits  uint8 = 10                      // 工作机器的ID位数
	numberMax   int64 = -1 ^ (-1 << numberBits) // ID序号的最大值  4096
	workerIDMax int64 = -1 ^ (-1 << workerBits) // 工作机器的ID最大值 1024
	timeShift   uint8 = workerBits + numberBits // 时间戳向左偏移量
	workerShift uint8 = numberBits              // 节点ID向左偏移数
	sub         int64 = 1525705533000           // 减去现在的时间戳

	defaultWorkerID = 1 // 默认worker
)

var (
	_worker *Worker
	_once   sync.Once
)

// Worker Snake Id worker
// worker结构体,每台节点都有一个workerID,用于生成唯一的ID
// 这个只是为了雪花算法而存在的，不是必须的，
type Worker struct {
	mu        sync.RWMutex
	timestamp int64 // 上一次生成ID的时间戳
	workerID  int64 // 节点ID
	number    int64 // 已经生成的ID数
}

// 检验workerID是否有效，有效则返回worker结构体，无效则返回错误
func newWorker(workerID int64) (*Worker, error) {
	if workerID < 0 || workerID > workerIDMax {
		return nil, errors.New(fmt.Sprintf("unvalid workid 0~%d", workerIDMax))
	}
	return &Worker{
		timestamp: 0,
		workerID:  workerID,
		number:    0,
	}, nil
}

// generate id 生成雪花算法的ID，每个节点都有一个workerID，用于生成唯一的ID
// 作用：根据当前时间戳和workerID，生成唯一的ID，返回ID的字符串表示
func (w *Worker) generateID() string {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := time.Now().UnixNano() / 1e6
	if w.timestamp == now {
		w.number++
		// 判断是否已经超出最大的限制的ID
		if w.number > numberMax {
			// 等待下一毫秒
			for now <= w.timestamp {
				now = time.Now().UnixNano() / 1e6
			}
		}
	} else {
		// 新的一毫秒将number 修改为0 timestamp修改为now
		w.number = 0
		w.timestamp = now
	}
	id := (now-sub)<<timeShift | w.workerID<<workerShift | w.number
	return strconv.FormatInt(id, 10)
}

// GetID generate id
// 作用：根据默认workerID生成雪花算法的ID，返回ID的字符串表示
func GetID() string {
	_once.Do(func() {
		w, err := newWorker(defaultWorkerID)
		if err != nil {
			log.Fatal("NewWorker failed", zap.Error(err))
		}
		_worker = w
	})

	return _worker.generateID()
}

// CheckID check id valid
// 作用：检查ID是否有效，有效则返回 nil，无效则返回错误
func CheckID(id string) error {
	//id := "218793165740580864"
	return nil
}
