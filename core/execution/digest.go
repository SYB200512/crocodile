package execution

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"unicode/utf8"
)

const (
	// RequestDigestVersionV1 is the only request_digest algorithm version this
	// binary produces or verifies.
	RequestDigestVersionV1 = 1
	// RequestDigestHexLength is the fixed lower-case SHA-256 hex length.
	RequestDigestHexLength = 64
)

func isEmptyCompensateParams(p *CompensateParams) bool {
	return p == nil || (p.Kind == CompensateKindObject && len(p.Object) == 0)
}

// validateDigestInput enforces the frozen trigger/field combination rules of
// section 7.2.2 before canonical encoding.
func validateDigestInput(k RootKey, in DigestInput) (*CompensateParams, error) {
	if err := ValidateTaskID(k.TaskID); err != nil {
		return nil, err
	}
	switch k.Trigger {
	case TriggerManual, TriggerRetry, TriggerCompensate:
	default:
		return nil, ErrInvalidTriggerType
	}
	if err := ValidateRequestID(k.RequestID); err != nil {
		return nil, err
	}
	switch k.Trigger {
	case TriggerManual:
		if in.RetryKind != RetryKindNone || in.RetryOfRootExecutionID != "" ||
			in.RetryOfNodeExecutionID != "" || in.CompensateOfRootExecutionID != "" {
			return nil, fmt.Errorf("%w: manual request has retry/compensate fields", ErrInvalidRequestParam)
		}
		if !isEmptyCompensateParams(in.CompensateParams) {
			return nil, fmt.Errorf("%w: manual request has compensate_params", ErrInvalidRequestParam)
		}
		return emptyCompensateObject(), nil
	case TriggerRetry:
		if in.CompensateOfRootExecutionID != "" {
			return nil, fmt.Errorf("%w: retry request has compensate_of_root_execution_id", ErrInvalidRequestParam)
		}
		if !isEmptyCompensateParams(in.CompensateParams) {
			return nil, fmt.Errorf("%w: retry request has compensate_params", ErrInvalidRequestParam)
		}
		if err := validateRefID("retry_of_root_execution_id", in.RetryOfRootExecutionID); err != nil {
			return nil, err
		}
		switch in.RetryKind {
		case RetryKindRoot:
			if in.RetryOfNodeExecutionID != "" {
				return nil, fmt.Errorf("%w: root retry must not set retry_of_node_execution_id", ErrInvalidRequestParam)
			}
		case RetryKindNode:
			if err := validateRefID("retry_of_node_execution_id", in.RetryOfNodeExecutionID); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("%w: retry request requires retry_kind root or node", ErrInvalidRequestParam)
		}
		return emptyCompensateObject(), nil
	case TriggerCompensate:
		if in.RetryKind != RetryKindNone || in.RetryOfRootExecutionID != "" || in.RetryOfNodeExecutionID != "" {
			return nil, fmt.Errorf("%w: compensate request has retry fields", ErrInvalidRequestParam)
		}
		if err := validateRefID("compensate_of_root_execution_id", in.CompensateOfRootExecutionID); err != nil {
			return nil, err
		}
		params := in.CompensateParams
		if params == nil || params.Kind == CompensateKindNull {
			params = emptyCompensateObject()
		}
		if err := ValidateCompensateParamsValue(params); err != nil {
			return nil, err
		}
		return params, nil
	}
	return nil, ErrInvalidTriggerType
}

// appendCanonicalString writes a v1 canonical JSON string: only ", \ and
// U+0000..U+001F are escaped (short escapes preferred, remaining controls as
// lower-case \u00xx); '/', '<', '>', '&', U+2028/U+2029 and non-ASCII are
// emitted verbatim as UTF-8.
func appendCanonicalString(buf *bytes.Buffer, s string) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w: string is not valid UTF-8", ErrInvalidRequestParam)
	}
	buf.WriteByte('"')
	for _, r := range s {
		if r == utf8.RuneError {
			// RuneError can also be a legitimate encoded U+FFFD; because the
			// string is valid UTF-8, a decoded RuneError here is the scalar
			// U+FFFD itself and is preserved verbatim per v1 rules.
		}
		switch r {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\b':
			buf.WriteString(`\b`)
		case '\f':
			buf.WriteString(`\f`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		default:
			if r >= 0 && r <= 0x1F {
				const hexDigits = "0123456789abcdef"
				buf.WriteString(`\u00`)
				buf.WriteByte(hexDigits[(r>>4)&0xF])
				buf.WriteByte(hexDigits[r&0xF])
			} else {
				buf.WriteRune(r)
			}
		}
	}
	buf.WriteByte('"')
	return nil
}

func appendCanonicalCompensateParams(buf *bytes.Buffer, p *CompensateParams) error {
	if p == nil {
		p = emptyCompensateObject()
	}
	if err := ValidateCompensateParamsValue(p); err != nil {
		return err
	}
	switch p.Kind {
	case CompensateKindNull:
		buf.WriteString("null")
	case CompensateKindBoolean:
		if p.Bool {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case CompensateKindInteger:
		buf.WriteString(strconv.FormatInt(p.Int, 10))
	case CompensateKindString:
		return appendCanonicalString(buf, p.String)
	case CompensateKindArray:
		buf.WriteByte('[')
		for i, item := range p.Array {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := appendCanonicalCompensateParams(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case CompensateKindObject:
		members := make([]CompensateParamMember, len(p.Object))
		copy(members, p.Object)
		sort.Slice(members, func(i, j int) bool { return members[i].Key < members[j].Key })
		buf.WriteByte('{')
		for i, m := range members {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := appendCanonicalString(buf, m.Key); err != nil {
				return err
			}
			buf.WriteByte(':')
			if err := appendCanonicalCompensateParams(buf, m.Value); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("%w: unsupported compensate_params kind %q", ErrInvalidRequestParam, p.Kind)
	}
	return nil
}

// CanonicalRequestJSONV1 returns the exact v1 canonical JSON bytes for the
// given RootKey/DigestInput. It validates the trigger/field matrix and all
// strings before encoding; no Go map is used for the top-level schema and
// nested object keys are sorted by UTF-8 bytes.
func CanonicalRequestJSONV1(k RootKey, in DigestInput) ([]byte, error) {
	params, err := validateDigestInput(k, in)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteString(`{"v":1,"trigger_type":`)
	if err := appendCanonicalString(&buf, string(k.Trigger)); err != nil {
		return nil, err
	}
	buf.WriteString(`,"task_id":`)
	if err := appendCanonicalString(&buf, k.TaskID); err != nil {
		return nil, err
	}
	buf.WriteString(`,"retry_kind":`)
	if err := appendCanonicalString(&buf, string(in.RetryKind)); err != nil {
		return nil, err
	}
	buf.WriteString(`,"retry_of_root_execution_id":`)
	retryRoot := ""
	retryNode := ""
	compRoot := ""
	if k.Trigger == TriggerRetry {
		retryRoot = in.RetryOfRootExecutionID
		if in.RetryKind == RetryKindNode {
			retryNode = in.RetryOfNodeExecutionID
		}
	}
	if k.Trigger == TriggerCompensate {
		compRoot = in.CompensateOfRootExecutionID
	}
	if err := appendCanonicalString(&buf, retryRoot); err != nil {
		return nil, err
	}
	buf.WriteString(`,"retry_of_node_execution_id":`)
	if err := appendCanonicalString(&buf, retryNode); err != nil {
		return nil, err
	}
	buf.WriteString(`,"compensate_of_root_execution_id":`)
	if err := appendCanonicalString(&buf, compRoot); err != nil {
		return nil, err
	}
	buf.WriteString(`,"compensate_params":`)
	if err := appendCanonicalCompensateParams(&buf, params); err != nil {
		return nil, err
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// ComputeRequestDigest returns lowercase hex SHA-256 of the v1 canonical JSON
// and the digest version. API triggers always produce ("<64 hex>", 1); auto
// triggers never have a request digest and return ("", 0) after TaskID and
// RequestID contract checks.
func ComputeRequestDigest(k RootKey, in DigestInput) (digest string, version int, err error) {
	if k.Trigger == TriggerAuto {
		if err := ValidateTaskID(k.TaskID); err != nil {
			return "", 0, err
		}
		if k.RequestID != "" {
			return "", 0, ErrInvalidRequestID
		}
		return "", 0, nil
	}
	canonical, err := CanonicalRequestJSONV1(k, in)
	if err != nil {
		return "", 0, err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), RequestDigestVersionV1, nil
}

func validateDigestHex(digest string) error {
	if len(digest) != RequestDigestHexLength {
		return ErrInvalidRequestDigest
	}
	for i := 0; i < len(digest); i++ {
		c := digest[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return ErrInvalidRequestDigest
	}
	return nil
}

// BuildAPIRequestKey computes the v1 request_digest and the v1 idempotency
// frame for a validated API request, returning the complete RootKey.
func BuildAPIRequestKey(req *ValidatedAPIRequest) (RootKey, error) {
	if req == nil {
		return RootKey{}, ErrInvalidRequestParam
	}
	switch req.Trigger {
	case TriggerManual, TriggerRetry, TriggerCompensate:
	default:
		return RootKey{}, ErrInvalidTriggerType
	}
	key := RootKey{
		TaskID:                      req.TaskID,
		Trigger:                     req.Trigger,
		RequestID:                   req.RequestID,
		RetryKind:                   req.RetryKind,
		RetryOfRootExecutionID:      req.RetryOfRootExecutionID,
		RetryOfNodeExecutionID:      req.RetryOfNodeExecutionID,
		CompensateOfRootExecutionID: req.CompensateOfRootExecutionID,
		Reason:                      req.Reason,
	}
	if req.Trigger == TriggerCompensate {
		if req.CompensateParams != nil {
			cp := *req.CompensateParams
			key.CompensateParams = &cp
		} else {
			key.CompensateParams = emptyCompensateObject()
		}
	}
	digest, version, err := ComputeRequestDigest(key, req.DigestInput())
	if err != nil {
		return RootKey{}, err
	}
	frame, _, err := BuildRootIdentity(key)
	if err != nil {
		return RootKey{}, err
	}
	key.RequestDigest = digest
	key.RequestDigestVersion = version
	key.IdempotencyKey = frame
	return key, nil
}

// BuildAutoRootKey builds the auto RootKey (TaskID + int64 plan_time_ms
// identity, no request_id and no digest). planTimeMs must be >= 0.
func BuildAutoRootKey(taskID string, planTimeMs int64) (RootKey, error) {
	if err := ValidateTaskID(taskID); err != nil {
		return RootKey{}, err
	}
	if planTimeMs < 0 {
		return RootKey{}, fmt.Errorf("%w: plan_time_ms must be >= 0", ErrInvalidRequestParam)
	}
	key := RootKey{
		TaskID:               taskID,
		Trigger:              TriggerAuto,
		PlanTimeMs:           planTimeMs,
		RequestDigestVersion: 0,
	}
	frame, _, err := BuildRootIdentity(key)
	if err != nil {
		return RootKey{}, err
	}
	key.IdempotencyKey = frame
	return key, nil
}

// VerifyRequestDigest compares an existing idempotent Root row against the
// current request without ever modifying persisted rows:
//   - auto rows: (version=0, digest="") is consistent;
//   - API rows: version 1 recomputes v1 digest and returns
//     ErrIdempotencyKeyConflict on mismatch;
//   - API rows with version 0 or any unknown version fail closed with
//     ErrIdempotencyDigestVersionUnsupported.
func VerifyRequestDigest(existing *RootExecution, k RootKey, in DigestInput) error {
	if existing == nil {
		return ErrNotFound
	}
	if existing.TaskID != k.TaskID || existing.Trigger != k.Trigger {
		return fmt.Errorf("%w: stored root identity mismatch", ErrInvalidIdentity)
	}
	if k.Trigger != TriggerAuto && existing.RequestID != k.RequestID {
		return fmt.Errorf("%w: stored root request_id mismatch", ErrInvalidIdentity)
	}
	if len(k.IdempotencyKey) > 0 && !bytes.Equal(existing.IdempotencyKey, k.IdempotencyKey) {
		return fmt.Errorf("%w: stored idempotency key mismatch", ErrInvalidIdentity)
	}
	switch existing.RequestDigestVersion {
	case 0:
		if existing.Trigger == TriggerAuto {
			if existing.RequestDigest != "" {
				return ErrIdempotencyKeyConflict
			}
			return nil
		}
		return ErrIdempotencyDigestVersionUnsupported
	case RequestDigestVersionV1:
		if existing.Trigger != TriggerAuto {
			digest, version, err := ComputeRequestDigest(k, in)
			if err != nil {
				return err
			}
			if version != RequestDigestVersionV1 {
				return ErrIdempotencyDigestVersionUnsupported
			}
			if existing.RequestDigest != digest {
				return ErrIdempotencyKeyConflict
			}
			return nil
		}
		// Auto rows must use (version=0, digest=""). A versioned auto row is
		// not a state this binary can validate.
		return ErrIdempotencyDigestVersionUnsupported
	default:
		return ErrIdempotencyDigestVersionUnsupported
	}
}
