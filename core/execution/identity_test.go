package execution

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func TestValidateTaskID(t *testing.T) {
	valid := []string{
		"1",
		"9",
		"10",
		"218793165740580864",
		"9223372036854775807",
	}
	for _, id := range valid {
		if err := ValidateTaskID(id); err != nil {
			t.Errorf("ValidateTaskID(%q) = %v, want nil", id, err)
		}
	}

	invalid := []string{
		"",
		"0",
		"01",
		"001",
		"-1",
		"+1",
		"1.0",
		"1e3",
		" 1",
		"1 ",
		"1\t",
		"1\n",
		"1 2",
		"T0",
		"abc",
		"１２３",                      // full-width digits, non-ASCII
		"١٢٣",                      // Arabic-Indic digits
		"9223372036854775808",      // MaxInt64 + 1
		"10000000000000000000",     // 20 digits, overflow
		"99999999999999999999",     // 20 digits
		"123456789012345678901234", // > 19 bytes
	}
	for _, id := range invalid {
		if err := ValidateTaskID(id); !errors.Is(err, ErrInvalidTaskID) {
			t.Errorf("ValidateTaskID(%q) = %v, want ErrInvalidTaskID", id, err)
		}
	}
}

func TestValidateRequestID(t *testing.T) {
	valid := []string{
		"req-1",
		"请求-1",
		"a b",
		strings.Repeat("x", 128),
		strings.Repeat("😀", 128), // 128 scalars, 512 UTF-8 bytes
	}
	for _, id := range valid {
		if err := ValidateRequestID(id); err != nil {
			t.Errorf("ValidateRequestID(%q) = %v, want nil", id, err)
		}
	}

	invalid := []string{
		"",
		" ",
		"\t\r\n",
		"\u00a0", // NBSP
		"\u3000", // ideographic space
		"a\x00b",
		"a\x1fb",
		"a\x7fb",
		strings.Repeat("x", 129),
		strings.Repeat("😀", 129),
		string([]byte{0xff, 0xfe}), // invalid UTF-8
	}
	for _, id := range invalid {
		if err := ValidateRequestID(id); !errors.Is(err, ErrInvalidRequestID) {
			t.Errorf("ValidateRequestID(%q) = %v, want ErrInvalidRequestID", id, err)
		}
	}
}

func TestEncodeIdempotencyKeyV1AutoKnownVectorAndRootID(t *testing.T) {
	key, rootID, err := BuildRootIdentity(RootKey{
		TaskID:     "218793165740580864",
		Trigger:    TriggerAuto,
		PlanTimeMs: 1700000000000,
	})
	if err != nil {
		t.Fatalf("BuildRootIdentity() error = %v", err)
	}
	wantHex := "0101000000123231383739333136353734303538303836340000018bcfe56800"
	if got := hex.EncodeToString(key); got != wantHex {
		t.Fatalf("auto frame = %s, want %s", got, wantHex)
	}
	if len(key) != 32 {
		t.Fatalf("auto frame len = %d, want 32", len(key))
	}
	// Independently computed SHA-256 prefix of the exact frame bytes.
	const wantRoot = "R-0213c371d7fae1ca5dc77bf3d2707ea015615787"
	if rootID != wantRoot {
		t.Fatalf("root execution id = %s, want %s", rootID, wantRoot)
	}
	if got := ComputeRootExecutionIDFromFrame(key); got != rootID {
		t.Fatalf("ComputeRootExecutionIDFromFrame = %s, want %s", got, rootID)
	}
	if len(rootID) != 42 || rootID[:2] != "R-" || strings.ToLower(rootID[2:]) != rootID[2:] {
		t.Fatalf("root execution id %q is not R- plus 40 lowercase hex", rootID)
	}
}

func TestEncodeIdempotencyKeyV1API(t *testing.T) {
	tests := []struct {
		trigger TriggerType
		code    byte
	}{
		{TriggerManual, 0x02},
		{TriggerRetry, 0x03},
		{TriggerCompensate, 0x04},
	}
	for _, tt := range tests {
		t.Run(string(tt.trigger), func(t *testing.T) {
			k := RootKey{TaskID: "123", Trigger: tt.trigger, RequestID: "Req-1", PlanTimeMs: 999}
			key, err := EncodeIdempotencyKeyV1(k)
			if err != nil {
				t.Fatalf("EncodeIdempotencyKeyV1() error = %v", err)
			}
			want := []byte{
				0x01, tt.code,
				0x00, 0x00, 0x00, 0x03, '1', '2', '3',
				0x00, 0x00, 0x00, 0x05, 'R', 'e', 'q', '-', '1',
			}
			if !bytes.Equal(key, want) {
				t.Fatalf("frame = %x, want %x", key, want)
			}
			// PlanTimeMs must not affect API identity.
			k2 := k
			k2.PlanTimeMs = 123456789
			key2, err := EncodeIdempotencyKeyV1(k2)
			if err != nil {
				t.Fatalf("EncodeIdempotencyKeyV1() error = %v", err)
			}
			if !bytes.Equal(key, key2) {
				t.Fatalf("PlanTimeMs changed API identity: %x vs %x", key, key2)
			}
		})
	}
}

func TestBinaryIdentityDistinguishesCaseSpaceAndUnicode(t *testing.T) {
	requestIDs := []string{
		"Abc",
		"abc",
		"a b",
		"a  b",
		"a ",
		" a",
		"é",       // NFC U+00E9
		"e\u0301", // NFD e + combining acute
	}
	seen := make(map[string]string, len(requestIDs))
	for _, rid := range requestIDs {
		key, rootID, err := BuildRootIdentity(RootKey{
			TaskID:    "123",
			Trigger:   TriggerManual,
			RequestID: rid,
		})
		if err != nil {
			t.Fatalf("BuildRootIdentity(%q) error = %v", rid, err)
		}
		encoded := hex.EncodeToString(key)
		if prev, ok := seen[encoded]; ok {
			t.Fatalf("identity collision between %q and %q: %s", prev, rid, encoded)
		}
		seen[encoded] = rid
		if rootID != ComputeRootExecutionIDFromFrame(key) {
			t.Fatalf("root id not derived from same frame for %q", rid)
		}
	}
}

func TestAPIAndAutoIdentityIsolation(t *testing.T) {
	autoKey, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID:     "123",
		Trigger:    TriggerAuto,
		PlanTimeMs: 1000,
	})
	if err != nil {
		t.Fatalf("auto encode error = %v", err)
	}
	manualKey, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID:    "123",
		Trigger:   TriggerManual,
		RequestID: "1000",
	})
	if err != nil {
		t.Fatalf("manual encode error = %v", err)
	}
	if bytes.Equal(autoKey, manualKey) {
		t.Fatal("auto and manual identities must not collide")
	}
	if autoKey[0] != 0x01 || manualKey[0] != 0x01 {
		t.Fatalf("version bytes = %x, %x", autoKey[0], manualKey[0])
	}
	if autoKey[1] != triggerCodeAuto || manualKey[1] != triggerCodeManual {
		t.Fatalf("trigger bytes = %x, %x", autoKey[1], manualKey[1])
	}

	// Auto identity must not silently accept a RequestID.
	if _, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID: "123", Trigger: TriggerAuto, PlanTimeMs: 1, RequestID: "req",
	}); !errors.Is(err, ErrInvalidRequestID) {
		t.Fatalf("auto with request id error = %v, want ErrInvalidRequestID", err)
	}
	// API identity requires a valid RequestID.
	if _, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID: "123", Trigger: TriggerManual, RequestID: "",
	}); !errors.Is(err, ErrInvalidRequestID) {
		t.Fatalf("api without request id error = %v, want ErrInvalidRequestID", err)
	}
	if _, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID: "123", Trigger: TriggerManual, RequestID: "123 ",
	}); err != nil {
		// API RequestID is an opaque value: trailing space is valid for RequestID.
		t.Fatalf("api request id with trailing space error = %v", err)
	}
}

func TestEncodeIdempotencyKeyV1MaxLengthsAndInvalidTrigger(t *testing.T) {
	// 19-digit TaskID + 8-byte plan => 33-byte auto frame.
	autoKey, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID:     "9223372036854775807",
		Trigger:    TriggerAuto,
		PlanTimeMs: 1700000000000,
	})
	if err != nil {
		t.Fatalf("max auto encode error = %v", err)
	}
	if len(autoKey) != MaxAutoFrameLength {
		t.Fatalf("max auto frame len = %d, want %d", len(autoKey), MaxAutoFrameLength)
	}

	// 19-digit TaskID + 128 four-byte emoji RequestID => 541-byte API frame.
	apiKey, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID:    "9223372036854775807",
		Trigger:   TriggerManual,
		RequestID: strings.Repeat("😀", 128),
	})
	if err != nil {
		t.Fatalf("max API encode error = %v", err)
	}
	if len(apiKey) != MaxAPIFrameLength {
		t.Fatalf("max API frame len = %d, want %d", len(apiKey), MaxAPIFrameLength)
	}
	if len(apiKey) > MaxIdempotencyKeyLen {
		t.Fatalf("API frame exceeds VARBINARY(640): %d", len(apiKey))
	}

	if _, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID: "123", Trigger: TriggerType("unknown"), RequestID: "r",
	}); !errors.Is(err, ErrInvalidTriggerType) {
		t.Fatalf("unknown trigger error = %v, want ErrInvalidTriggerType", err)
	}

	// Raw trailing-space TaskID must be rejected, never trimmed.
	if _, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID: "123 ", Trigger: TriggerManual, RequestID: "r",
	}); !errors.Is(err, ErrInvalidTaskID) {
		t.Fatalf("trailing space TaskID error = %v, want ErrInvalidTaskID", err)
	}
}

func TestRootExecutionIDUsesFrameNotDelimitedString(t *testing.T) {
	key, rootID, err := BuildRootIdentity(RootKey{
		TaskID: "218793165740580864", Trigger: TriggerAuto, PlanTimeMs: 1700000000000,
	})
	if err != nil {
		t.Fatal(err)
	}
	delimited := []byte("auto|218793165740580864|1700000000000")
	if rootID == ComputeRootExecutionIDFromFrame(delimited) {
		t.Fatal("root id must not be derived from delimiter-joined fields")
	}
	if len(key) == 0 || rootID != ComputeRootExecutionIDFromFrame(key) {
		t.Fatal("root id must be derived from exact idempotency key frame")
	}
	// A single changed bit in the frame must change the derived id.
	changed := append([]byte(nil), key...)
	changed[len(changed)-1] ^= 0x01
	if rootID == ComputeRootExecutionIDFromFrame(changed) {
		t.Fatal("different frame produced identical root id")
	}
}

func TestSplitSQLStatements(t *testing.T) {
	sql := `-- leading comment; with semicolon
CREATE TABLE a (id INT);
/* block; comment */
INSERT INTO a VALUES ('x;y');
-- trailing comment
UPDATE a SET id = 2`
	stmts := splitSQLStatements(sql)
	if len(stmts) != 3 {
		t.Fatalf("splitSQLStatements() = %d statements, want 3: %#v", len(stmts), stmts)
	}
	if !strings.Contains(stmts[1], "'x;y'") {
		t.Fatalf("quoted semicolon was split: %q", stmts[1])
	}
}
