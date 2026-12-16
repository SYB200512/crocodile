package tasktype

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/utils/define"
)

const (
	// DefaultExitCode default err code if not get run task code
	DefaultExitCode int = -1
)

// TaskRuner run task interface
// Please Implment io.ReadCloser
// reader last 3 byte must be exit code
// 定义执行器接口TaskRuner, 用于执行任务。
type TaskRuner interface {
	//Run执行任务，返回任务运行日志的读取器和取消函数
	Run(ctx context.Context) (out io.ReadCloser)
	//Type返回任务类型
	Type() string
}

// GetDataRun get task type
// get api or code
// 获取任务执行器，根据任务请求类型创建不同的执行器。
// 如果任务类型不支持，返回错误。
// 如果任务类型是 Code，返回 DataCode 执行器。
// 如果任务类型是 API，返回 DataAPI 执行器。
func GetDataRun(t *pb.TaskReq) (TaskRuner, error) {
	switch define.TaskType(t.TaskType) {
	case define.Code:
		var code DataCode
		//Unmarshal将任务数据从字节数组转换为DataCode结构体
		err := json.Unmarshal(t.TaskData, &code)
		if err != nil {
			return nil, err
		}
		// 任务代码的语言描述
		code.LangDesc = code.Lang.String()
		return code, err

	case define.API:
		var api DataAPI
		err := json.Unmarshal(t.TaskData, &api)
		if err != nil {
			return nil, err
		}
		if api.Header == nil {
			api.Header = make(map[string]string)
		}
		return api, err

	default:
		err := fmt.Errorf("Unsupport TaskType %d", t.TaskType)
		return nil, err
	}
}
