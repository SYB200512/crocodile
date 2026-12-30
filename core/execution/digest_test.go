package execution

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

const manualCanonicalGolden = `{"v":1,"trigger_type":"manual","task_id":"123","retry_kind":"","retry_of_root_execution_id":"","retry_of_node_execution_id":"","compensate_of_root_execution_id":"","compensate_params":{}}`

func mustAPIKey(t *testing.T, body string, trigger TriggerType) (RootKey, *ValidatedAPIRequest) {
	t.Helper()
	req, err := ParseAPIRequestRaw([]byte(body), trigger)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw() error = %v", err)
	}
	key, err := BuildAPIRequestKey(req)
	if err != nil {
		t.Fatalf("BuildAPIRequestKey() error = %v", err)
	}
	return key, req
}

func TestCanonicalRequestJSONV1ManualGolden(t *testing.T) {
	key := RootKey{TaskID: "123", Trigger: TriggerManual, RequestID: "req"}
	canonical, err := CanonicalRequestJSONV1(key, DigestInput{})
	if err != nil {
		t.Fatalf("CanonicalRequestJSONV1() error = %v", err)
	}
	if string(canonical) != manualCanonicalGolden {
		t.Fatalf("canonical = %s\nwant      = %s", canonical, manualCanonicalGolden)
	}
	sum := sha256.Sum256([]byte(manualCanonicalGolden))
	wantDigest := hex.EncodeToString(sum[:])
	digest, version, err := ComputeRequestDigest(key, DigestInput{})
	if err != nil {
		t.Fatalf("ComputeRequestDigest() error = %v", err)
	}
	if version != 1 || digest != wantDigest || len(digest) != 64 {
		t.Fatalf("digest=%q version=%d, want %q version 1", digest, version, wantDigest)
	}
}

func TestComputeRequestDigestStableAndOrderIndependent(t *testing.T) {
	body1 := `{"task_id":"123","request_id":"req-1"}`
	body2 := `{"request_id":"req-1","task_id":"123"}`
	k1, _ := mustAPIKey(t, body1, TriggerManual)
	k2, _ := mustAPIKey(t, body2, TriggerManual)
	if k1.RequestDigest != k2.RequestDigest || k1.RequestDigestVersion != 1 {
		t.Fatalf("digests differ for reordered fields: %q vs %q", k1.RequestDigest, k2.RequestDigest)
	}
	if !bytes.Equal(k1.IdempotencyKey, k2.IdempotencyKey) {
		t.Fatal("idempotency frames differ for same identity")
	}
	// RequestID is not part of request_digest.
	k3, _ := mustAPIKey(t, `{"task_id":"123","request_id":"req-2"}`, TriggerManual)
	if k3.RequestDigest != k1.RequestDigest {
		t.Fatalf("digest must not include request_id: %q vs %q", k3.RequestDigest, k1.RequestDigest)
	}
	if bytes.Equal(k3.IdempotencyKey, k1.IdempotencyKey) {
		t.Fatal("different request_id must produce different idempotency frames")
	}
	if _, err := BuildAPIRequestKey(&ValidatedAPIRequest{Trigger: TriggerAuto, TaskID: "123"}); !errors.Is(err, ErrInvalidTriggerType) {
		t.Fatalf("auto BuildAPIRequestKey err = %v, want ErrInvalidTriggerType", err)
	}
}

func TestComputeRequestDigestTaskIDAndTriggerDifferences(t *testing.T) {
	d1, _, err := ComputeRequestDigest(RootKey{TaskID: "123", Trigger: TriggerManual, RequestID: "r"}, DigestInput{})
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	d2, _, err := ComputeRequestDigest(RootKey{TaskID: "124", Trigger: TriggerManual, RequestID: "r"}, DigestInput{})
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	if d1 == d2 {
		t.Fatal("different task_id must produce different digests")
	}
	if _, _, err := ComputeRequestDigest(RootKey{TaskID: "123", Trigger: TriggerManual, RequestID: "r"}, DigestInput{RetryKind: RetryKindRoot}); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("manual with retry kind err = %v", err)
	}
	if _, _, err := ComputeRequestDigest(RootKey{TaskID: "123", Trigger: TriggerManual, RequestID: ""}, DigestInput{}); !errors.Is(err, ErrInvalidRequestID) {
		t.Fatalf("empty request id err = %v", err)
	}
	if _, _, err := ComputeRequestDigest(RootKey{TaskID: "0123", Trigger: TriggerManual, RequestID: "r"}, DigestInput{}); !errors.Is(err, ErrInvalidTaskID) {
		t.Fatalf("invalid task id err = %v", err)
	}
}

func TestComputeRequestDigestAuto(t *testing.T) {
	key, err := BuildAutoRootKey("123", 1700000000000)
	if err != nil {
		t.Fatalf("BuildAutoRootKey() error = %v", err)
	}
	digest, version, err := ComputeRequestDigest(key, DigestInput{})
	if err != nil {
		t.Fatalf("auto ComputeRequestDigest() error = %v", err)
	}
	if digest != "" || version != 0 {
		t.Fatalf("auto digest = %q version = %d, want empty/0", digest, version)
	}
	if len(key.IdempotencyKey) == 0 {
		t.Fatal("auto idempotency key empty")
	}
	key2, err := BuildAutoRootKey("123", 1700000000001)
	if err != nil {
		t.Fatalf("BuildAutoRootKey() error = %v", err)
	}
	if bytes.Equal(key.IdempotencyKey, key2.IdempotencyKey) {
		t.Fatal("different plan_time_ms must produce different auto identity frames")
	}
	if _, err := BuildAutoRootKey("0", 0); !errors.Is(err, ErrInvalidTaskID) {
		t.Fatalf("invalid auto task id err = %v", err)
	}
	if _, err := BuildAutoRootKey("123", -1); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("negative plan time err = %v", err)
	}
}

func TestComputeRequestDigestRetryAndCompensateFields(t *testing.T) {
	rootKey := RootKey{TaskID: "123", Trigger: TriggerRetry, RequestID: "r"}
	if _, _, err := ComputeRequestDigest(rootKey, DigestInput{RetryKind: RetryKindRoot}); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("missing retry root id err = %v", err)
	}
	if _, _, err := ComputeRequestDigest(rootKey, DigestInput{RetryKind: RetryKindRoot, RetryOfRootExecutionID: "R-1", RetryOfNodeExecutionID: "N-1"}); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("root retry with node id err = %v", err)
	}
	dRoot, _, err := ComputeRequestDigest(rootKey, DigestInput{RetryKind: RetryKindRoot, RetryOfRootExecutionID: "R-1"})
	if err != nil {
		t.Fatalf("root retry digest error = %v", err)
	}
	dNode, _, err := ComputeRequestDigest(rootKey, DigestInput{RetryKind: RetryKindNode, RetryOfRootExecutionID: "R-1", RetryOfNodeExecutionID: "N-1"})
	if err != nil {
		t.Fatalf("node retry digest error = %v", err)
	}
	if dRoot == dNode {
		t.Fatal("root retry and node retry digests must differ")
	}
	dRoot2, _, err := ComputeRequestDigest(rootKey, DigestInput{RetryKind: RetryKindRoot, RetryOfRootExecutionID: "R-2"})
	if err != nil {
		t.Fatalf("root retry digest error = %v", err)
	}
	if dRoot == dRoot2 {
		t.Fatal("different retry_of_root_execution_id must change digest")
	}
	if _, _, err := ComputeRequestDigest(RootKey{TaskID: "123", Trigger: TriggerRetry, RequestID: "r"}, DigestInput{RetryKind: RetryKindRoot, RetryOfRootExecutionID: "R-1", RetryOfNodeExecutionID: "N-1"}); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("unexpected error: %v", err)
	}

	compKey := RootKey{TaskID: "123", Trigger: TriggerCompensate, RequestID: "c"}
	if _, _, err := ComputeRequestDigest(compKey, DigestInput{}); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("missing compensate root id err = %v", err)
	}
	empty, _, err := ComputeRequestDigest(compKey, DigestInput{CompensateOfRootExecutionID: "R-1"})
	if err != nil {
		t.Fatalf("empty compensate digest error = %v", err)
	}
	emptyObj, err := CompensateParamsFromJSON(`{}`)
	if err != nil {
		t.Fatalf("params error = %v", err)
	}
	withEmptyObj, _, err := ComputeRequestDigest(compKey, DigestInput{CompensateOfRootExecutionID: "R-1", CompensateParams: emptyObj})
	if err != nil {
		t.Fatalf("empty object digest error = %v", err)
	}
	if empty != withEmptyObj {
		t.Fatal("missing compensate_params and {} must have the same digest")
	}
	if _, _, err := ComputeRequestDigest(compKey, DigestInput{CompensateOfRootExecutionID: "R-1", CompensateParams: &CompensateParams{Kind: CompensateKindInteger, Int: 1}}); err != nil {
		// Non-object params are allowed by v1 six-type rules; canonicalization
		// must succeed instead of erroring.
		t.Fatalf("top-level integer compensate_params should be valid per v1 six-type rules: %v", err)
	}
}

func TestCompensateParamsCanonicalEncoding(t *testing.T) {
	key := RootKey{TaskID: "123", Trigger: TriggerCompensate, RequestID: "c"}
	base := DigestInput{CompensateOfRootExecutionID: "R-1"}

	p1, err := CompensateParamsFromJSON(`{"b":"<&>","a":1,"u":"任务","z":[true,null,-0]}`)
	if err != nil {
		t.Fatalf("parse p1: %v", err)
	}
	p2, err := CompensateParamsFromJSON(`{"z":[true,null,0],"a":1,"u":"\u4efb\u52a1","b":"<&>"}`)
	if err != nil {
		t.Fatalf("parse p2: %v", err)
	}
	c1, err := CanonicalRequestJSONV1(key, DigestInput{CompensateOfRootExecutionID: "R-1", CompensateParams: p1})
	if err != nil {
		t.Fatalf("canonical p1: %v", err)
	}
	c2, err := CanonicalRequestJSONV1(key, DigestInput{CompensateOfRootExecutionID: "R-1", CompensateParams: p2})
	if err != nil {
		t.Fatalf("canonical p2: %v", err)
	}
	if string(c1) != string(c2) {
		t.Fatalf("canonical differ:\n%s\n%s", c1, c2)
	}
	// No HTML escaping and no unnecessary unicode escaping.
	if !strings.Contains(string(c1), `"b":"<&>"`) || !strings.Contains(string(c1), `"u":"任务"`) {
		t.Fatalf("canonical escaping unexpected: %s", c1)
	}
	// -0 normalized to 0; array order preserved.
	if !strings.Contains(string(c1), `"z":[true,null,0]`) {
		t.Fatalf("canonical -0/array unexpected: %s", c1)
	}

	// Control characters: standard short escapes preferred, others lowercase \u00xx.
	p3, err := CompensateParamsFromJSON(`{"s":"a\nb\u0001\u001fc\u007fd\t"}`)
	if err != nil {
		t.Fatalf("parse p3: %v", err)
	}
	c3, err := CanonicalRequestJSONV1(key, DigestInput{CompensateOfRootExecutionID: "R-1", CompensateParams: p3})
	if err != nil {
		t.Fatalf("canonical p3: %v", err)
	}
	if !strings.Contains(string(c3), `"s":"a\nb\u0001\u001fc`+"\x7f"+`d\t"`) {
		t.Fatalf("canonical control escaping unexpected: %s", c3)
	}

	// Different value types produce different digests.
	pInt, _ := CompensateParamsFromJSON(`{"x":1}`)
	pStr, _ := CompensateParamsFromJSON(`{"x":"1"}`)
	dInt, _, _ := ComputeRequestDigest(key, DigestInput{CompensateOfRootExecutionID: "R-1", CompensateParams: pInt})
	dStr, _, _ := ComputeRequestDigest(key, DigestInput{CompensateOfRootExecutionID: "R-1", CompensateParams: pStr})
	if dInt == dStr {
		t.Fatal("int 1 and string \"1\" must produce different digests")
	}
	d1, _, _ := ComputeRequestDigest(key, DigestInput{CompensateOfRootExecutionID: "R-1", CompensateParams: p1})
	d2, _, _ := ComputeRequestDigest(key, base)
	if d1 == d2 {
		t.Fatal("non-empty params must differ from empty params")
	}
}

func TestVerifyRequestDigestMatrix(t *testing.T) {
	key := RootKey{TaskID: "123", Trigger: TriggerManual, RequestID: "r"}
	digest, version, err := ComputeRequestDigest(key, DigestInput{})
	if err != nil {
		t.Fatalf("digest error = %v", err)
	}
	key.RequestDigest = digest
	key.RequestDigestVersion = version
	key.IdempotencyKey, _, err = BuildRootIdentity(key)
	if err != nil {
		t.Fatalf("identity error = %v", err)
	}
	baseRoot := &RootExecution{
		RootExecutionID:      ComputeRootExecutionIDFromFrame(key.IdempotencyKey),
		TaskID:               key.TaskID,
		Trigger:              TriggerManual,
		RequestID:            key.RequestID,
		IdempotencyKey:       key.IdempotencyKey,
		RequestDigest:        digest,
		RequestDigestVersion: 1,
	}
	if err := VerifyRequestDigest(baseRoot, key, DigestInput{}); err != nil {
		t.Fatalf("matching digest error = %v", err)
	}
	mismatch := *baseRoot
	mismatch.RequestDigest = strings.Repeat("0", 64)
	if err := VerifyRequestDigest(&mismatch, key, DigestInput{}); !errors.Is(err, ErrIdempotencyKeyConflict) {
		t.Fatalf("digest mismatch err = %v, want ErrIdempotencyKeyConflict", err)
	}
	v0 := *baseRoot
	v0.RequestDigestVersion = 0
	if err := VerifyRequestDigest(&v0, key, DigestInput{}); !errors.Is(err, ErrIdempotencyDigestVersionUnsupported) {
		t.Fatalf("API version 0 err = %v, want ErrIdempotencyDigestVersionUnsupported", err)
	}
	v2 := *baseRoot
	v2.RequestDigestVersion = 2
	if err := VerifyRequestDigest(&v2, key, DigestInput{}); !errors.Is(err, ErrIdempotencyDigestVersionUnsupported) {
		t.Fatalf("unknown version err = %v, want ErrIdempotencyDigestVersionUnsupported", err)
	}

	autoKey, err := BuildAutoRootKey("123", 1000)
	if err != nil {
		t.Fatalf("auto key error = %v", err)
	}
	autoRoot := &RootExecution{
		TaskID:               autoKey.TaskID,
		Trigger:              TriggerAuto,
		PlanTimeMs:           autoKey.PlanTimeMs,
		IdempotencyKey:       autoKey.IdempotencyKey,
		RequestDigest:        "",
		RequestDigestVersion: 0,
	}
	if err := VerifyRequestDigest(autoRoot, autoKey, DigestInput{}); err != nil {
		t.Fatalf("auto version 0 empty digest err = %v", err)
	}
	badAuto := *autoRoot
	badAuto.RequestDigest = strings.Repeat("a", 64)
	if err := VerifyRequestDigest(&badAuto, autoKey, DigestInput{}); !errors.Is(err, ErrIdempotencyKeyConflict) {
		t.Fatalf("auto non-empty digest err = %v, want conflict", err)
	}
	if err := VerifyRequestDigest(nil, key, DigestInput{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("nil existing err = %v", err)
	}
}
