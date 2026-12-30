package execution

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// idempotencyKeyFormatVersion is byte 0 of every v1 identity frame.
	idempotencyKeyFormatVersion byte = 0x01

	triggerCodeAuto       byte = 0x01
	triggerCodeManual     byte = 0x02
	triggerCodeRetry      byte = 0x03
	triggerCodeCompensate byte = 0x04

	MaxTaskIDLength      = 19
	MaxRequestIDRunes    = 128
	MaxRequestIDBytes    = 512
	MaxIdempotencyKeyLen = 640
	MaxAPIFrameLength    = 541
	MaxAutoFrameLength   = 33
)

// ValidateTaskID validates the caller's observable TaskID string against the
// frozen ^[1-9][0-9]{0,18}$ contract and int64 positive range.
//
// It never trims, lowercases, normalizes or converts the input. API callers
// pass the raw HTTP TaskID string (so explicit trailing spaces are rejected);
// auto/history callers pass the value returned by MySQL's default CHAR(20)
// read (only currently observable invalid values can be rejected).
func ValidateTaskID(taskID string) error {
	if len(taskID) < 1 || len(taskID) > MaxTaskIDLength {
		return ErrInvalidTaskID
	}
	if taskID[0] < '1' || taskID[0] > '9' {
		return ErrInvalidTaskID
	}
	for i := 1; i < len(taskID); i++ {
		if taskID[i] < '0' || taskID[i] > '9' {
			return ErrInvalidTaskID
		}
	}
	if _, err := strconv.ParseInt(taskID, 10, 64); err != nil {
		return ErrInvalidTaskID
	}
	return nil
}

// ValidateRequestID validates the decoded RequestID string according to the
// phase 5 contract (7.2.1): non-empty, not all whitespace, valid UTF-8, no
// C0/DEL control characters, 1..128 Unicode scalars.
//
// Raw HTTP JSON body token/duplicate-key/escape validation (7.2.4) is a
// separate earlier layer implemented in rawjson.go.
func ValidateRequestID(requestID string) error {
	if requestID == "" {
		return ErrInvalidRequestID
	}
	if strings.TrimSpace(requestID) == "" {
		return ErrInvalidRequestID
	}
	if !utf8.ValidString(requestID) {
		return ErrInvalidRequestID
	}
	count := 0
	for _, r := range requestID {
		if r <= 0x1F || r == 0x7F {
			return ErrInvalidRequestID
		}
		count++
		if count > MaxRequestIDRunes {
			return ErrInvalidRequestID
		}
	}
	if count < 1 || len(requestID) > MaxRequestIDBytes {
		return ErrInvalidRequestID
	}
	return nil
}

func triggerCode(trigger TriggerType) (byte, bool, error) {
	switch trigger {
	case TriggerAuto:
		return triggerCodeAuto, false, nil
	case TriggerManual:
		return triggerCodeManual, true, nil
	case TriggerRetry:
		return triggerCodeRetry, true, nil
	case TriggerCompensate:
		return triggerCodeCompensate, true, nil
	default:
		return 0, false, ErrInvalidTriggerType
	}
}

// EncodeIdempotencyKeyV1 returns the v1 length-prefixed binary identity frame F
// defined in section 7.2.3. The returned bytes are also the exact SHA-256 input
// for ComputeRootExecutionIDFromFrame.
//
// Frame layout (all integers big-endian):
//
//	[0]      format_version = 0x01
//	[1]      trigger_code (auto=0x01, manual=0x02, retry=0x03, compensate=0x04)
//	[2:6]    task_id_len (uint32)
//	[6:6+N]  task_id ASCII bytes (1..19)
//	auto:    int64 plan_time_ms (8 bytes two's complement)
//	API:     uint32 request_id_len + request_id UTF-8 bytes (1..512)
func EncodeIdempotencyKeyV1(k RootKey) ([]byte, error) {
	if err := ValidateTaskID(k.TaskID); err != nil {
		return nil, err
	}
	code, isAPI, err := triggerCode(k.Trigger)
	if err != nil {
		return nil, err
	}

	taskIDBytes := []byte(k.TaskID)
	frameLen := 1 + 1 + 4 + len(taskIDBytes)
	var requestIDBytes []byte
	if isAPI {
		if err := ValidateRequestID(k.RequestID); err != nil {
			return nil, err
		}
		requestIDBytes = []byte(k.RequestID)
		frameLen += 4 + len(requestIDBytes)
	} else {
		// Auto identity never contains RequestID; auto rows persist request_id=''.
		if k.RequestID != "" {
			return nil, ErrInvalidRequestID
		}
		frameLen += 8
	}
	if frameLen > MaxIdempotencyKeyLen {
		return nil, ErrInvalidIdentity
	}
	if isAPI && frameLen > MaxAPIFrameLength {
		return nil, ErrInvalidIdentity
	}
	if !isAPI && frameLen > MaxAutoFrameLength {
		return nil, ErrInvalidIdentity
	}

	frame := make([]byte, 0, frameLen)
	frame = append(frame, idempotencyKeyFormatVersion, code)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(taskIDBytes)))
	frame = append(frame, taskIDBytes...)
	if isAPI {
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(requestIDBytes)))
		frame = append(frame, requestIDBytes...)
	} else {
		frame = binary.BigEndian.AppendUint64(frame, uint64(k.PlanTimeMs))
	}
	if len(frame) != frameLen || len(frame) > MaxIdempotencyKeyLen {
		return nil, ErrInvalidIdentity
	}
	return frame, nil
}

// ComputeRootExecutionIDFromFrame derives
// "R-" + lowercaseHex(SHA-256(frame))[:40] (42 ASCII characters).
// SHA-256 input is exactly the complete binary frame, with no delimiters,
// secondary encoding or root/v2 prefix.
func ComputeRootExecutionIDFromFrame(frame []byte) string {
	sum := sha256.Sum256(frame)
	encoded := hex.EncodeToString(sum[:])
	return "R-" + encoded[:40]
}

// BuildRootIdentity encodes RootKey exactly once and returns both the persisted
// idempotency_key (F) and the RootExecutionID derived from the same F.
func BuildRootIdentity(k RootKey) (idempotencyKey []byte, rootExecutionID string, err error) {
	frame, err := EncodeIdempotencyKeyV1(k)
	if err != nil {
		return nil, "", err
	}
	return frame, ComputeRootExecutionIDFromFrame(frame), nil
}
