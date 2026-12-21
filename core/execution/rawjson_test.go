package execution

import (
	"errors"
	"strings"
	"testing"
)

func TestParseAPIRequestRawManualValid(t *testing.T) {
	body := []byte(`{"task_id":"9223372036854775807","request_id":"req-1"}`)
	req, err := ParseAPIRequestRaw(body, TriggerManual)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw() error = %v", err)
	}
	if req.TaskID != "9223372036854775807" || req.RequestID != "req-1" || req.Trigger != TriggerManual {
		t.Fatalf("parsed = %+v", req)
	}
	if req.RetryKind != RetryKindNone || req.RetryOfRootExecutionID != "" || req.CompensateOfRootExecutionID != "" {
		t.Fatalf("unexpected retry/compensate fields: %+v", req)
	}
}

func TestParseAPIRequestRawRequestIDCases(t *testing.T) {
	cases := []struct {
		name string
		body string
		ok   bool
	}{
		{"valid", `{"task_id":"123","request_id":"Request-A"}`, true},
		{"valid trailing space", `{"task_id":"123","request_id":"abc "}`, true},
		{"valid non-ascii", `{"task_id":"123","request_id":"任务-é"}`, true},
		{"valid escaped A equals A", `{"task_id":"123","request_id":"\u0041"}`, true},
		{"missing", `{"task_id":"123"}`, false},
		{"null", `{"task_id":"123","request_id":null}`, false},
		{"number", `{"task_id":"123","request_id":123}`, false},
		{"boolean", `{"task_id":"123","request_id":true}`, false},
		{"array", `{"task_id":"123","request_id":[]}`, false},
		{"object", `{"task_id":"123","request_id":{}}`, false},
		{"empty", `{"task_id":"123","request_id":""}`, false},
		{"whitespace only", `{"task_id":"123","request_id":" \t\r\n"}`, false},
		{"raw control", "{\"task_id\":\"123\",\"request_id\":\"a\x01b\"}", false},
		{"escaped NUL", `{"task_id":"123","request_id":"\u0000"}`, false},
		{"escaped DEL", `{"task_id":"123","request_id":"a\u007fb"}`, false},
		{"invalid escape", `{"task_id":"123","request_id":"a\xb"}`, false},
		{"lone high surrogate", `{"task_id":"123","request_id":"\uD800"}`, false},
		{"lone low surrogate", `{"task_id":"123","request_id":"\uDC00"}`, false},
		{"high followed by non-low", `{"task_id":"123","request_id":"\uD800\u0041"}`, false},
		{"valid surrogate pair", `{"task_id":"123","request_id":"\uD83D\uDE00"}`, true},
		{"too many runes", `{"task_id":"123","request_id":"` + strings.Repeat("a", 129) + `"}`, false},
		{"duplicate request_id", `{"task_id":"123","request_id":"a","request_id":"b"}`, false},
		{"duplicate escaped key", `{"task_id":"123","request_id":"a","\u0072equest_id":"b"}`, false},
		{"invalid utf8", "{\"task_id\":\"123\",\"request_id\":\"a\xffb\"}", false},
		{"request id wins over bad task", `{"task_id":123,"request_id":""}`, false},
		{"request id wins over duplicate other key", `{"request_id":"","task_id":"123","task_id":"456"}`, false},
		{"request id wins over malformed number", `{"n":01,"task_id":"123","request_id":123}`, false},
		{"valid escape slash", `{"task_id":"123","request_id":"a\/b"}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := ParseAPIRequestRaw([]byte(tc.body), TriggerManual)
			if tc.ok {
				if err != nil {
					t.Fatalf("unexpected error: %v (req=%+v)", err, req)
				}
				return
			}
			if !errors.Is(err, ErrInvalidRequestID) {
				t.Fatalf("err = %v, want ErrInvalidRequestID (req=%+v)", err, req)
			}
		})
	}
}

func TestParseAPIRequestRawRequestIDDecodedValue(t *testing.T) {
	// \u0041 and \/ decode to A and /; identity uses decoded UTF-8 bytes.
	req, err := ParseAPIRequestRaw([]byte(`{"task_id":"123","request_id":"\u0041\/B"}`), TriggerManual)
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	if req.RequestID != "A/B" {
		t.Fatalf("RequestID = %q, want %q", req.RequestID, "A/B")
	}
	// Combining sequence must not be normalized.
	req2, err := ParseAPIRequestRaw([]byte(`{"task_id":"123","request_id":"e\u0301"}`), TriggerManual)
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	if req2.RequestID != "e\u0301" || req2.RequestID == "é" {
		t.Fatalf("RequestID = %q, NFD/NFC normalization must not happen", req2.RequestID)
	}
}

func TestParseAPIRequestRawTaskIDCases(t *testing.T) {
	cases := []struct {
		name string
		body string
		ok   bool
		code error
	}{
		{"valid", `{"task_id":"1","request_id":"r"}`, true, nil},
		{"valid max", `{"task_id":"9223372036854775807","request_id":"r"}`, true, nil},
		{"json number", `{"task_id":123,"request_id":"r"}`, false, ErrInvalidRequestParam},
		{"negative number", `{"task_id":-1,"request_id":"r"}`, false, ErrInvalidRequestParam},
		{"float number", `{"task_id":1.0,"request_id":"r"}`, false, ErrInvalidRequestParam},
		{"empty", `{"task_id":"","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"leading zero", `{"task_id":"0123","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"zero", `{"task_id":"0","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"leading spaces", `{"task_id":" 123","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"trailing space", `{"task_id":"123 ","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"plus sign", `{"task_id":"+123","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"minus sign", `{"task_id":"-123","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"overflow int64", `{"task_id":"9223372036854775808","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"too long", `{"task_id":"12345678901234567890","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"non-digit", `{"task_id":"12a","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"missing", `{"request_id":"r"}`, false, ErrInvalidRequestParam},
		{"null", `{"task_id":null,"request_id":"r"}`, false, ErrInvalidRequestParam},
		{"invalid json", `{"task_id":"123","request_id":"r"`, false, ErrInvalidRequestParam},
		{"trailing comma", `{"task_id":"123","request_id":"r",}`, false, ErrInvalidRequestParam},
		{"trailing garbage", `{"task_id":"123","request_id":"r"} x`, false, ErrInvalidRequestParam},
		{"duplicate task_id", `{"task_id":"123","task_id":"456","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"invalid utf8 in task_id", "{\"task_id\":\"12\xff3\",\"request_id\":\"r\"}", false, ErrInvalidRequestParam},
		{"invalid escape in task_id", `{"task_id":"12\q3","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"lone surrogate in task_id", `{"task_id":"\uD800","request_id":"r"}`, false, ErrInvalidRequestParam},
		{"duplicate unknown key", `{"task_id":"123","request_id":"r","x":1,"x":2}`, false, ErrInvalidRequestParam},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := ParseAPIRequestRaw([]byte(tc.body), TriggerManual)
			if tc.ok {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if req.TaskID != "123" && req.TaskID != "1" && req.TaskID != "9223372036854775807" {
					t.Fatalf("unexpected TaskID %q", req.TaskID)
				}
				return
			}
			if !errors.Is(err, tc.code) {
				t.Fatalf("err = %v, want %v (req=%+v)", err, tc.code, req)
			}
		})
	}
}

func TestParseAPIRequestRawRetryAndCompensate(t *testing.T) {
	// Retry root.
	req, err := ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"r1","retry_of_root_execution_id":"R-abc"}`), TriggerRetry)
	if err != nil {
		t.Fatalf("retry root error = %v", err)
	}
	if req.RetryKind != RetryKindRoot || req.RetryOfRootExecutionID != "R-abc" || req.RetryOfNodeExecutionID != "" {
		t.Fatalf("retry root = %+v", req)
	}
	// Retry node inferred from retry_of_node_execution_id.
	req, err = ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"r2","retry_of_root_execution_id":"R-abc","retry_of_node_execution_id":"N-def"}`), TriggerRetry)
	if err != nil {
		t.Fatalf("retry node error = %v", err)
	}
	if req.RetryKind != RetryKindNode || req.RetryOfNodeExecutionID != "N-def" {
		t.Fatalf("retry node = %+v", req)
	}
	// Missing retry reference.
	if _, err := ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"r3"}`), TriggerRetry); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("missing retry ref err = %v", err)
	}
	// Empty retry reference.
	if _, err := ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"r3","retry_of_root_execution_id":""}`), TriggerRetry); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("empty retry ref err = %v", err)
	}
	// Wrong type retry reference.
	if _, err := ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"r3","retry_of_root_execution_id":123}`), TriggerRetry); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("wrong type retry ref err = %v", err)
	}

	// Compensate with missing params normalized to {}.
	req, err = ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"c1","compensate_of_root_execution_id":"R-orig"}`), TriggerCompensate)
	if err != nil {
		t.Fatalf("compensate error = %v", err)
	}
	if req.CompensateParams == nil || req.CompensateParams.Kind != CompensateKindObject || len(req.CompensateParams.Object) != 0 {
		t.Fatalf("default params = %+v", req.CompensateParams)
	}
	// Null params -> {}.
	req, err = ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"c2","compensate_of_root_execution_id":"R-orig","compensate_params":null}`), TriggerCompensate)
	if err != nil {
		t.Fatalf("compensate null error = %v", err)
	}
	if req.CompensateParams.Kind != CompensateKindObject || len(req.CompensateParams.Object) != 0 {
		t.Fatalf("null params = %+v", req.CompensateParams)
	}
	// Integer/string/array/nested object params preserved.
	raw := `{"task_id":"100","request_id":"c3","compensate_of_root_execution_id":"R-orig",` +
		`"compensate_params":{"b":[1,-0,true,null,"任务"],"a":9223372036854775807,"nested":{"z":"\u0001"}}}`
	req, err = ParseAPIRequestRaw([]byte(raw), TriggerCompensate)
	if err != nil {
		t.Fatalf("compensate params error = %v", err)
	}
	if req.CompensateParams.Kind != CompensateKindObject || len(req.CompensateParams.Object) != 3 {
		t.Fatalf("params = %+v", req.CompensateParams)
	}

	badParams := []string{
		`{"x":1.0}`,
		`{"x":1e3}`,
		`{"x":1E3}`,
		`{"x":9223372036854775808}`,
		`{"x":-9223372036854775809}`,
		`{"x":1,"x":2}`,
		`{"x":{"y":1,"y":2}}`,
		`{"x":01}`,
	}
	for _, p := range badParams {
		body := `{"task_id":"100","request_id":"c4","compensate_of_root_execution_id":"R-orig","compensate_params":` + p + `}`
		if _, err := ParseAPIRequestRaw([]byte(body), TriggerCompensate); !errors.Is(err, ErrInvalidRequestParam) {
			t.Fatalf("params %s err = %v, want ErrInvalidRequestParam", p, err)
		}
	}
	if _, err := ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"c5"}`), TriggerCompensate); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("missing compensate_of_root err = %v", err)
	}
	// Auto is not an API trigger.
	if _, err := ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"c6"}`), TriggerAuto); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("auto trigger err = %v", err)
	}
}

func TestParseAPIRequestRawEmptyBody(t *testing.T) {
	if _, err := ParseAPIRequestRaw(nil, TriggerManual); !errors.Is(err, ErrInvalidRequestID) {
		t.Fatalf("empty body err = %v, want ErrInvalidRequestID", err)
	}
	if _, err := ParseAPIRequestRaw([]byte("   "), TriggerManual); !errors.Is(err, ErrInvalidRequestID) {
		t.Fatalf("blank body err = %v, want ErrInvalidRequestID", err)
	}
}

func TestParseAPIRequestRawRejectsDuplicateKeysInsideCompensate(t *testing.T) {
	body := `{"task_id":"100","request_id":"c","compensate_of_root_execution_id":"R-orig","compensate_params":{"a":1,"a":2}}`
	_, err := ParseAPIRequestRaw([]byte(body), TriggerCompensate)
	if !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("err = %v, want ErrInvalidRequestParam", err)
	}
}
