package task

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/labulaka521/crocodile/core/execution"
)

func setupP5TriggerEngine(t *testing.T) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/api/v1/task/manual", RunManualAPI)
	r.POST("/api/v1/task/retry/root", RunRetryRootAPI)
	r.POST("/api/v1/task/retry/node", RunRetryNodeAPI)
	r.POST("/api/v1/task/compensate", RunCompensateAPI)
	return r
}

func withP5CreateStub(t *testing.T, fn func(context.Context, *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error)) {
	t.Helper()
	old := createP5APIRequest
	createP5APIRequest = fn
	t.Cleanup(func() { createP5APIRequest = old })
}

func TestP5HTTPManualRetryCompensateContract(t *testing.T) {
	engine := setupP5TriggerEngine(t)
	var got *execution.ValidatedAPIRequest
	var calls int
	withP5CreateStub(t, func(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error) {
		calls++
		got = req
		created := req.RequestID != "dup-request"
		status := execution.RootPending
		if !created {
			status = execution.RootRunning
		}
		return &execution.RootExecution{
			RootExecutionID: "R-p5-http-root",
			TaskID:          req.TaskID,
			Trigger:         req.Trigger,
			Status:          status,
		}, created, nil
	})

	do := func(path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		engine.ServeHTTP(w, req)
		return w
	}

	// Manual first create -> 201.
	w := do("/api/v1/task/manual", `{"task_id":"100","request_id":"manual-1"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("manual status = %d body=%s", w.Code, w.Body.String())
	}
	var resp rootCreateResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.RootExecutionID != "R-p5-http-root" || resp.RequestID != "manual-1" || resp.TaskID != "100" ||
		resp.TriggerType != string(execution.TriggerManual) || !resp.Created && resp.Status == "" {
		t.Fatalf("manual response = %+v", resp)
	}
	// Same RequestID existing -> 200 created=false.
	w = do("/api/v1/task/manual", `{"task_id":"100","request_id":"dup-request"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("duplicate request status = %d body=%s", w.Code, w.Body.String())
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || resp.Created {
		t.Fatalf("duplicate response = (%+v, %v), want created=false", resp, err)
	}

	// Root retry.
	w = do("/api/v1/task/retry/root", `{"task_id":"100","request_id":"retry-root-1","retry_of_root_execution_id":"R-src"}`)
	if w.Code != http.StatusCreated || got == nil || got.Trigger != execution.TriggerRetry ||
		got.RetryOfRootExecutionID != "R-src" || got.RetryOfNodeExecutionID != "" {
		t.Fatalf("root retry = status %d body=%s got=%+v", w.Code, w.Body.String(), got)
	}
	// Node retry.
	w = do("/api/v1/task/retry/node", `{"task_id":"100","request_id":"retry-node-1","retry_of_root_execution_id":"R-src","retry_of_node_execution_id":"N-1"}`)
	if w.Code != http.StatusCreated || got == nil || got.RetryKind != execution.RetryKindNode ||
		got.RetryOfNodeExecutionID != "N-1" {
		t.Fatalf("node retry = status %d body=%s got=%+v", w.Code, w.Body.String(), got)
	}
	// Compensate.
	w = do("/api/v1/task/compensate", `{"task_id":"100","request_id":"comp-1","compensate_of_root_execution_id":"R-src","compensate_params":{"version":"v2"}}`)
	validCompParams := got != nil && got.CompensateParams != nil && len(got.CompensateParams.Object) == 1 &&
		got.CompensateParams.Object[0].Key == "version" && got.CompensateParams.Object[0].Value != nil &&
		got.CompensateParams.Object[0].Value.String == "v2"
	if w.Code != http.StatusCreated || got == nil || got.Trigger != execution.TriggerCompensate ||
		got.CompensateOfRootExecutionID != "R-src" || got.RetryOfRootExecutionID != "" || !validCompParams {
		t.Fatalf("compensate = status %d body=%s got=%+v", w.Code, w.Body.String(), got)
	}
	if calls != 5 {
		t.Fatalf("stub calls = %d, want 5", calls)
	}

	// Endpoint structure mismatch.
	w = do("/api/v1/task/retry/root", `{"task_id":"100","request_id":"retry-root-bad","retry_of_root_execution_id":"R-src","retry_of_node_execution_id":"N-1"}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("retry/root with node field status = %d body=%s", w.Code, w.Body.String())
	}
	w = do("/api/v1/task/retry/node", `{"task_id":"100","request_id":"retry-node-bad","retry_of_root_execution_id":"R-src"}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("retry/node without node field status = %d body=%s", w.Code, w.Body.String())
	}
}

func TestP5HTTPValidationAndErrorMapping(t *testing.T) {
	engine := setupP5TriggerEngine(t)
	calls := 0
	withP5CreateStub(t, func(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error) {
		calls++
		return &execution.RootExecution{RootExecutionID: "R-1", TaskID: req.TaskID, Trigger: req.Trigger, Status: execution.RootPending}, true, nil
	})
	do := func(path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		engine.ServeHTTP(w, req)
		return w
	}
	cases := []struct {
		name string
		path string
		body string
		code string
	}{
		{"missing_request_id", "/api/v1/task/manual", `{"task_id":"100"}`, "INVALID_REQUEST_ID"},
		{"invalid_request_id", "/api/v1/task/manual", `{"task_id":"100","request_id":"bad\nid"}`, "INVALID_REQUEST_ID"},
		{"duplicate_json_key", "/api/v1/task/manual", `{"task_id":"100","task_id":"101","request_id":"ok"}`, "INVALID_REQUEST_PARAM"},
		{"duplicate_request_id", "/api/v1/task/manual", `{"task_id":"100","request_id":"ok","request_id":"ok2"}`, "INVALID_REQUEST_ID"},
		{"invalid_task_id", "/api/v1/task/manual", `{"task_id":"abc","request_id":"ok"}`, "INVALID_REQUEST_PARAM"},
		{"invalid_compensate_source", "/api/v1/task/compensate", `{"task_id":"100","request_id":"ok","compensate_of_root_execution_id":""}`, "INVALID_REQUEST_PARAM"},
	}
	for _, tc := range cases {
		w := do(tc.path, tc.body)
		var e apiErrorResponse
		if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil {
			t.Fatalf("%s decode error body: %v body=%s", tc.name, err, w.Body.String())
		}
		if w.Code != http.StatusBadRequest || e.Code != tc.code || e.Retryable {
			t.Fatalf("%s = status %d body=%+v, want 400 %s", tc.name, w.Code, e, tc.code)
		}
	}
	if calls != 0 {
		t.Fatalf("service called %d times for invalid requests, want 0", calls)
	}

	// Conflict mapping and request_id echo.
	withP5CreateStub(t, func(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error) {
		return nil, false, execution.ErrIdempotencyKeyConflict
	})
	w := do("/api/v1/task/manual", `{"task_id":"100","request_id":"conflict-1"}`)
	var e apiErrorResponse
	_ = json.Unmarshal(w.Body.Bytes(), &e)
	if w.Code != http.StatusConflict || e.Code != "IDEMPOTENCY_KEY_CONFLICT" || e.RequestID != "conflict-1" || e.Retryable {
		t.Fatalf("conflict = status %d body=%+v", w.Code, e)
	}

	// Store failure then retry same request succeeds -> 503 retryable, then 201.
	failFirst := true
	withP5CreateStub(t, func(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error) {
		if failFirst {
			failFirst = false
			return nil, false, execution.ErrExecutionStoreUnavailable
		}
		return &execution.RootExecution{RootExecutionID: "R-retry-ok", TaskID: req.TaskID, Trigger: req.Trigger, Status: execution.RootPending}, true, nil
	})
	w = do("/api/v1/task/manual", `{"task_id":"100","request_id":"retry-after-fail"}`)
	e = apiErrorResponse{}
	_ = json.Unmarshal(w.Body.Bytes(), &e)
	if w.Code != http.StatusServiceUnavailable || e.Code != "EXECUTION_STORE_UNAVAILABLE" || !e.Retryable {
		t.Fatalf("store failure = status %d body=%+v", w.Code, e)
	}
	w = do("/api/v1/task/manual", `{"task_id":"100","request_id":"retry-after-fail"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("retry after failure status = %d body=%s", w.Code, w.Body.String())
	}

	// Unsupported digest version conflict.
	withP5CreateStub(t, func(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error) {
		return nil, false, execution.ErrIdempotencyDigestVersionUnsupported
	})
	w = do("/api/v1/task/manual", `{"task_id":"100","request_id":"digest-version"}`)
	if w.Code != http.StatusConflict {
		t.Fatalf("digest version status = %d body=%s", w.Code, w.Body.String())
	}

	// Unexpected error maps to 500.
	withP5CreateStub(t, func(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error) {
		return nil, false, errors.New("boom")
	})
	w = do("/api/v1/task/manual", `{"task_id":"100","request_id":"boom-1"}`)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("internal error status = %d body=%s", w.Code, w.Body.String())
	}
}
