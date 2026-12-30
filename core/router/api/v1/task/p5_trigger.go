package task

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/schedule"
)

// newP5MasterExecutor 与 createP5APIRequest 可在测试中替换。
var newP5MasterExecutor = func() *schedule.MasterExecutor {
	return schedule.NewMasterExecutor()
}

var createP5APIRequest = func(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error) {
	return newP5MasterExecutor().CreateAPIRequestValidated(ctx, req)
}

const maxP5APIBodyBytes = 1 << 20

type rootCreateResponse struct {
	RootExecutionID string `json:"root_execution_id"`
	RequestID       string `json:"request_id"`
	TaskID          string `json:"task_id"`
	TriggerType     string `json:"trigger_type"`
	Status          string `json:"status"`
	Created         bool   `json:"created"`
}

type apiErrorResponse struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
	Retryable bool   `json:"retryable"`
}

// RunManualAPI 处理 API manual 触发（POST /api/v1/task/manual）。
func RunManualAPI(c *gin.Context) {
	handleP5Trigger(c, execution.TriggerManual)
}

// RunRetryRootAPI 处理整树重试（POST /api/v1/task/retry/root）。
func RunRetryRootAPI(c *gin.Context) {
	handleP5Trigger(c, execution.TriggerRetry)
}

// RunRetryNodeAPI 处理单节点重试（POST /api/v1/task/retry/node）。
func RunRetryNodeAPI(c *gin.Context) {
	handleP5Trigger(c, execution.TriggerRetry)
}

// RunCompensateAPI 处理补偿执行（POST /api/v1/task/compensate）。
func RunCompensateAPI(c *gin.Context) {
	handleP5Trigger(c, execution.TriggerCompensate)
}

func handleP5Trigger(c *gin.Context, trigger execution.TriggerType) {
	body, err := readP5RawBody(c)
	if err != nil {
		writeP5APIError(c, http.StatusBadRequest, "INVALID_REQUEST_PARAM", err.Error(), "", false)
		return
	}
	req, err := execution.ParseAPIRequestRaw(body, trigger)
	if err != nil {
		writeP5APIError(c, http.StatusBadRequest, p5ErrorCode(err), err.Error(), "", false)
		return
	}
	// 端点与请求结构匹配：/retry/root 不允许 retry_of_node_execution_id；
	// /retry/node 必须提供 retry_of_node_execution_id。
	if c.FullPath() == "/api/v1/task/retry/root" && req.RetryKind == execution.RetryKindNode {
		writeP5APIError(c, http.StatusBadRequest, "INVALID_REQUEST_PARAM", "retry_of_node_execution_id is not allowed for root retry", req.RequestID, false)
		return
	}
	if c.FullPath() == "/api/v1/task/retry/node" && req.RetryKind != execution.RetryKindNode {
		writeP5APIError(c, http.StatusBadRequest, "INVALID_REQUEST_PARAM", "retry_of_node_execution_id is required for node retry", req.RequestID, false)
		return
	}
	if err := execution.ValidateRequestID(req.RequestID); err != nil {
		writeP5APIError(c, http.StatusBadRequest, "INVALID_REQUEST_ID", err.Error(), "", false)
		return
	}
	if err := execution.ValidateTaskID(req.TaskID); err != nil {
		writeP5APIError(c, http.StatusBadRequest, "INVALID_REQUEST_PARAM", err.Error(), req.RequestID, false)
		return
	}
	root, created, err := createP5APIRequest(c.Request.Context(), req)
	if err != nil {
		status, code := p5HTTPError(err)
		writeP5APIError(c, status, code, err.Error(), req.RequestID, status == http.StatusServiceUnavailable)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	c.JSON(status, rootCreateResponse{
		RootExecutionID: root.RootExecutionID,
		RequestID:       req.RequestID,
		TaskID:          root.TaskID,
		TriggerType:     string(root.Trigger),
		Status:          string(root.Status),
		Created:         created,
	})
}

func readP5RawBody(c *gin.Context) ([]byte, error) {
	if c.Request.Body == nil {
		return nil, errors.New("request body is empty")
	}
	body, err := io.ReadAll(io.LimitReader(c.Request.Body, maxP5APIBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxP5APIBodyBytes {
		return nil, errors.New("request body is too large")
	}
	return body, nil
}

func p5ErrorCode(err error) string {
	if errors.Is(err, execution.ErrInvalidRequestID) {
		return "INVALID_REQUEST_ID"
	}
	return "INVALID_REQUEST_PARAM"
}

func p5HTTPError(err error) (int, string) {
	switch {
	case errors.Is(err, execution.ErrInvalidRequestID):
		return http.StatusBadRequest, "INVALID_REQUEST_ID"
	case errors.Is(err, execution.ErrInvalidTaskID),
		errors.Is(err, execution.ErrInvalidRequestParam),
		errors.Is(err, execution.ErrRetryTargetNotEligible),
		errors.Is(err, execution.ErrCompensateTargetNotEligible),
		errors.Is(err, execution.ErrTaskNotFound):
		return http.StatusBadRequest, "INVALID_ARGUMENT"
	case errors.Is(err, execution.ErrExecutionIngressPaused):
		return http.StatusServiceUnavailable, "EXECUTION_INGRESS_PAUSED"
	case errors.Is(err, execution.ErrLegacyExecutionPathActive):
		return http.StatusServiceUnavailable, "NEW_EXECUTION_PATH_DISABLED"
	case errors.Is(err, execution.ErrIdempotencyKeyConflict):
		return http.StatusConflict, "IDEMPOTENCY_KEY_CONFLICT"
	case errors.Is(err, execution.ErrIdempotencyDigestVersionUnsupported):
		return http.StatusConflict, "IDEMPOTENCY_DIGEST_VERSION_UNSUPPORTED"
	case errors.Is(err, execution.ErrExecutionStoreUnavailable),
		errors.Is(err, execution.ErrNotWritablePrimary),
		errors.Is(err, execution.ErrExecutionDeadlock),
		errors.Is(err, execution.ErrStaleFencingToken),
		errors.Is(err, execution.ErrTokenNotActive):
		return http.StatusServiceUnavailable, "EXECUTION_STORE_UNAVAILABLE"
	default:
		return http.StatusInternalServerError, "INTERNAL_ERROR"
	}
}

func writeP5APIError(c *gin.Context, status int, code, message, requestID string, retryable bool) {
	c.JSON(status, apiErrorResponse{
		Code:      code,
		Message:   message,
		RequestID: requestID,
		Retryable: retryable,
	})
}
