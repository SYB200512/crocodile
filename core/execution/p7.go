package execution

import (
	"context"
	"database/sql"
	"errors"
)

// TaskHasExecutionRoots 返回任务是否已经创建过至少一个第五阶段执行 Root。
// P7 灰度路径固定依赖该事实：只要任务存在新执行链路 Root，后续调度与恢复
// 都必须继续走新执行状态机，不能因 LegacyExecutionPath 开关回退到旧路径。
func TaskHasExecutionRoots(ctx context.Context, taskID string) (bool, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var one int
	err = conn.QueryRowContext(ctx,
		"SELECT 1 FROM `crocodile_task_execution` WHERE task_id = ? LIMIT 1", taskID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, storeUnavailable("check task execution roots", err)
	}
	return true, nil
}
