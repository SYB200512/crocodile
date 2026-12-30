package task

import (
	"net/http"
	"testing"

	"github.com/labulaka521/crocodile/core/execution"
)

func TestP7P5HTTPErrorGrayGateMapping(t *testing.T) {
	cases := []struct {
		err  error
		want int
		code string
	}{
		{execution.ErrExecutionIngressPaused, http.StatusServiceUnavailable, "EXECUTION_INGRESS_PAUSED"},
		{execution.ErrLegacyExecutionPathActive, http.StatusServiceUnavailable, "NEW_EXECUTION_PATH_DISABLED"},
	}
	for _, tc := range cases {
		status, code := p5HTTPError(tc.err)
		if status != tc.want || code != tc.code {
			t.Fatalf("p5HTTPError(%v) = (%d,%s), want (%d,%s)", tc.err, status, code, tc.want, tc.code)
		}
	}
}
