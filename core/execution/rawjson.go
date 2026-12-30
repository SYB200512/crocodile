package execution

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// rawKind is the preserved JSON token type of a raw request node.
type rawKind uint8

const (
	rawNull rawKind = iota
	rawBool
	rawNumber
	rawString
	rawArray
	rawObject
)

type rawMember struct {
	key   string
	value *rawNode
}

type rawNode struct {
	kind   rawKind
	str    string
	boolV  bool
	numRaw string
	arr    []*rawNode
	obj    []rawMember
}

// CompensateKind is the canonical v1 type tag of a compensate_params value.
type CompensateKind string

const (
	CompensateKindNull    CompensateKind = "null"
	CompensateKindObject  CompensateKind = "object"
	CompensateKindArray   CompensateKind = "array"
	CompensateKindString  CompensateKind = "string"
	CompensateKindBoolean CompensateKind = "boolean"
	CompensateKindInteger CompensateKind = "integer"
)

// CompensateParamMember is one object entry of compensate_params. Duplicate
// keys are rejected during raw parsing, so keys are unique.
type CompensateParamMember struct {
	Key   string
	Value *CompensateParams
}

// CompensateParams is the validated token tree of compensate_params. It keeps
// int64 values and array order directly, never passing through
// map[string]any/float64, so canonical encoding is exact.
type CompensateParams struct {
	Kind   CompensateKind
	String string
	Bool   bool
	Int    int64
	Array  []*CompensateParams
	Object []CompensateParamMember
}

// DigestInput carries the business parameters that take part in the v1
// request_digest (request_id is deliberately excluded).
type DigestInput struct {
	RetryKind                   RetryKind
	RetryOfRootExecutionID      string
	RetryOfNodeExecutionID      string
	CompensateOfRootExecutionID string
	CompensateParams            *CompensateParams
}

// ValidatedAPIRequest is the result of the raw HTTP JSON body validation layer
// (section 7.2.4). Every field originates from the preserved token tree.
type ValidatedAPIRequest struct {
	Trigger                     TriggerType
	TaskID                      string
	RequestID                   string
	RetryKind                   RetryKind
	RetryOfRootExecutionID      string
	RetryOfNodeExecutionID      string
	CompensateOfRootExecutionID string
	CompensateParams            *CompensateParams
	Reason                      string
}

// DigestInput returns the digest input for this validated request.
func (r *ValidatedAPIRequest) DigestInput() DigestInput {
	if r == nil {
		return DigestInput{}
	}
	in := DigestInput{
		RetryKind:                   r.RetryKind,
		RetryOfRootExecutionID:      r.RetryOfRootExecutionID,
		RetryOfNodeExecutionID:      r.RetryOfNodeExecutionID,
		CompensateOfRootExecutionID: r.CompensateOfRootExecutionID,
	}
	if r.Trigger == TriggerCompensate {
		in.CompensateParams = r.CompensateParams
	}
	return in
}

type rawParser struct {
	data       []byte
	pos        int
	requestErr error
	paramErr   error
	fatal      bool
}

func (p *rawParser) setRequestErr(format string, args ...interface{}) {
	if p.requestErr == nil {
		p.requestErr = fmt.Errorf("%w: %s", ErrInvalidRequestID, fmt.Sprintf(format, args...))
	}
}

func (p *rawParser) setParamErr(format string, args ...interface{}) {
	if p.paramErr == nil {
		p.paramErr = fmt.Errorf("%w: %s", ErrInvalidRequestParam, fmt.Sprintf(format, args...))
	}
}

func (p *rawParser) skipWS() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func hexVal(b byte) (int, bool) {
	switch {
	case b >= '0' && b <= '9':
		return int(b - '0'), true
	case b >= 'a' && b <= 'f':
		return int(b-'a') + 10, true
	case b >= 'A' && b <= 'F':
		return int(b-'A') + 10, true
	default:
		return 0, false
	}
}

func (p *rawParser) parseHex4() (rune, bool) {
	if p.pos+4 > len(p.data) {
		return 0, false
	}
	var v rune
	for i := 0; i < 4; i++ {
		d, ok := hexVal(p.data[p.pos+i])
		if !ok {
			return 0, false
		}
		v = v<<4 | rune(d)
	}
	p.pos += 4
	return v, true
}

// parseString parses a JSON string starting at the opening quote. Errors are
// reported through onErr (requestErr inside top-level request_id, paramErr
// elsewhere). String-level errors are recoverable so that a later/invalid
// request_id can still take precedence per 7.2.4.
// Returns (decoded, ok). ok=false means fatal EOF/unterminated string.
func (p *rawParser) parseString(onErr func(format string, args ...interface{})) (string, bool) {
	p.pos++ // opening quote
	var buf bytes.Buffer
	for p.pos < len(p.data) {
		b := p.data[p.pos]
		switch {
		case b == '"':
			p.pos++
			return buf.String(), true
		case b == '\\':
			p.pos++
			if p.pos >= len(p.data) {
				onErr("unterminated escape")
				return buf.String(), false
			}
			esc := p.data[p.pos]
			p.pos++
			switch esc {
			case '"', '\\', '/':
				buf.WriteByte(esc)
			case 'b':
				buf.WriteByte('\b')
			case 'f':
				buf.WriteByte('\f')
			case 'n':
				buf.WriteByte('\n')
			case 'r':
				buf.WriteByte('\r')
			case 't':
				buf.WriteByte('\t')
			case 'u':
				hi, ok := p.parseHex4()
				if !ok {
					onErr("invalid \\u escape")
					// Recovery: skip up to 4 non-structural bytes.
					for i := 0; i < 4 && p.pos < len(p.data) && p.data[p.pos] != '"' && p.data[p.pos] != '\\'; i++ {
						p.pos++
					}
					continue
				}
				if hi >= 0xD800 && hi <= 0xDBFF {
					// High surrogate must be followed by \uDC00..\uDFFF.
					if p.pos+1 < len(p.data) && p.data[p.pos] == '\\' && p.data[p.pos+1] == 'u' {
						saved := p.pos
						p.pos += 2
						lo, ok := p.parseHex4()
						if ok && lo >= 0xDC00 && lo <= 0xDFFF {
							cp := rune(0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00))
							buf.WriteRune(cp)
							continue
						}
						_ = saved
						onErr("invalid low surrogate after high surrogate")
						// The consumed \uXXXX was invalid; continue after it.
						continue
					}
					onErr("isolated high surrogate")
					continue
				}
				if hi >= 0xDC00 && hi <= 0xDFFF {
					onErr("isolated low surrogate")
					continue
				}
				if !utf8.ValidRune(hi) {
					onErr("invalid unicode code point")
					continue
				}
				buf.WriteRune(hi)
			default:
				onErr("invalid escape \\%c", esc)
			}
		case b < 0x20:
			onErr("unescaped control character 0x%02x", b)
			p.pos++
		case b < utf8.RuneSelf:
			buf.WriteByte(b)
			p.pos++
		default:
			r, size := utf8.DecodeRune(p.data[p.pos:])
			if r == utf8.RuneError && size == 1 {
				onErr("invalid utf-8 byte 0x%02x", b)
				p.pos++
				continue
			}
			buf.Write(p.data[p.pos : p.pos+size])
			p.pos += size
		}
	}
	onErr("unterminated string")
	return buf.String(), false
}

func isNumberDelimiter(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', ',', '}', ']', ':', '{', '[', '"':
		return true
	default:
		return false
	}
}

// validateJSONNumber checks the strict JSON number grammar while preserving the
// raw lexeme. Invalid numbers are recorded as parameter errors but do not abort
// the scan (to preserve request_id error precedence).
func validateJSONNumber(raw string) bool {
	if raw == "" {
		return false
	}
	i := 0
	if raw[i] == '-' {
		i++
		if i >= len(raw) {
			return false
		}
	}
	if raw[i] == '0' {
		i++
		if i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			return false // leading zero
		}
	} else if raw[i] >= '1' && raw[i] <= '9' {
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < len(raw) && raw[i] == '.' {
		i++
		start := i
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	if i < len(raw) && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		if i < len(raw) && (raw[i] == '+' || raw[i] == '-') {
			i++
		}
		start := i
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(raw)
}

func (p *rawParser) parseNumber() *rawNode {
	start := p.pos
	for p.pos < len(p.data) && !isNumberDelimiter(p.data[p.pos]) {
		p.pos++
	}
	raw := string(p.data[start:p.pos])
	if !validateJSONNumber(raw) {
		if p.fatal {
			return &rawNode{kind: rawNumber, numRaw: raw}
		}
		p.setParamErr("invalid number literal %q", raw)
	}
	return &rawNode{kind: rawNumber, numRaw: raw}
}

func (p *rawParser) parseLiteral(word string, node *rawNode, onErr func(format string, args ...interface{})) *rawNode {
	if p.pos+len(word) <= len(p.data) && string(p.data[p.pos:p.pos+len(word)]) == word {
		p.pos += len(word)
		return node
	}
	// Consume an invalid literal token up to a delimiter so scanning can
	// continue and request_id errors still win.
	start := p.pos
	for p.pos < len(p.data) && !isNumberDelimiter(p.data[p.pos]) {
		p.pos++
	}
	if p.pos == start {
		p.pos++
	}
	onErr("invalid literal %q", string(p.data[start:p.pos]))
	return nil
}

// parseValue parses one JSON value. It returns (node, ok). ok=false means a
// fatal structural error occurred.
func (p *rawParser) parseValue(depth int, onErr func(format string, args ...interface{})) (*rawNode, bool) {
	if depth > 128 {
		onErr("nesting too deep")
		return nil, false
	}
	p.skipWS()
	if p.pos >= len(p.data) {
		onErr("unexpected end of json")
		return nil, false
	}
	switch p.data[p.pos] {
	case '{':
		return p.parseObject(depth, false, onErr)
	case '[':
		return p.parseArray(depth, onErr)
	case '"':
		s, ok := p.parseString(onErr)
		if !ok {
			return nil, false
		}
		return &rawNode{kind: rawString, str: s}, true
	case 't':
		n := p.parseLiteral("true", &rawNode{kind: rawBool, boolV: true}, onErr)
		return n, n != nil
	case 'f':
		n := p.parseLiteral("false", &rawNode{kind: rawBool, boolV: false}, onErr)
		return n, n != nil
	case 'n':
		n := p.parseLiteral("null", &rawNode{kind: rawNull}, onErr)
		return n, n != nil
	default:
		if p.data[p.pos] == '-' || (p.data[p.pos] >= '0' && p.data[p.pos] <= '9') {
			return p.parseNumber(), true
		}
		onErr("unexpected character %q", p.data[p.pos])
		return nil, false
	}
}

func (p *rawParser) parseArray(depth int, onErr func(format string, args ...interface{})) (*rawNode, bool) {
	p.pos++ // [
	node := &rawNode{kind: rawArray}
	p.skipWS()
	if p.pos < len(p.data) && p.data[p.pos] == ']' {
		p.pos++
		return node, true
	}
	for {
		v, ok := p.parseValue(depth+1, onErr)
		if !ok {
			return nil, false
		}
		node.arr = append(node.arr, v)
		p.skipWS()
		if p.pos >= len(p.data) {
			onErr("unterminated array")
			return nil, false
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
			p.skipWS()
			if p.pos < len(p.data) && p.data[p.pos] == ']' {
				onErr("trailing comma in array")
				return nil, false
			}
		case ']':
			p.pos++
			return node, true
		default:
			onErr("expected ',' or ']' in array")
			return nil, false
		}
	}
}

// parseObject parses a JSON object. For the top-level object request_id key and
// value errors are classified as request_id errors; duplicate request_id keys
// are also request_id errors. All other object-layer errors are parameter
// errors (recoverable where possible).
func (p *rawParser) parseObject(depth int, isTop bool, onErr func(format string, args ...interface{})) (*rawNode, bool) {
	p.pos++ // {
	node := &rawNode{kind: rawObject}
	seen := make(map[string]struct{})
	p.skipWS()
	if p.pos < len(p.data) && p.data[p.pos] == '}' {
		p.pos++
		return node, true
	}
	for {
		p.skipWS()
		if p.pos >= len(p.data) {
			p.setParamErr("unterminated object")
			return nil, false
		}
		if p.data[p.pos] != '"' {
			p.setParamErr("expected string object key")
			return nil, false
		}
		// Object key string errors are parameter errors (other structure).
		key, ok := p.parseString(func(format string, args ...interface{}) {
			p.setParamErr(format, args...)
		})
		if !ok {
			return nil, false
		}
		// Key strings must not contain invalid decoded content; parseString
		// already recorded any decode error as paramErr.
		p.skipWS()
		if p.pos >= len(p.data) || p.data[p.pos] != ':' {
			p.setParamErr("expected ':' after object key")
			return nil, false
		}
		p.pos++
		p.skipWS()

		isRequestID := isTop && key == "request_id"
		var valErr func(format string, args ...interface{})
		if isRequestID {
			valErr = func(format string, args ...interface{}) {
				p.setRequestErr(format, args...)
			}
		} else {
			valErr = func(format string, args ...interface{}) {
				p.setParamErr(format, args...)
			}
		}
		// Detect duplicates before appending. Duplicate detection uses the
		// decoded key string (byte exact).
		_, dup := seen[key]
		if dup {
			if isRequestID {
				p.setRequestErr("duplicate request_id key")
			} else {
				p.setParamErr("duplicate object key %q", key)
			}
		}
		value, ok := p.parseValue(depth+1, valErr)
		if !ok {
			return nil, false
		}
		if !dup {
			seen[key] = struct{}{}
			node.obj = append(node.obj, rawMember{key: key, value: value})
		}
		p.skipWS()
		if p.pos >= len(p.data) {
			p.setParamErr("unterminated object")
			return nil, false
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
			p.skipWS()
			if p.pos < len(p.data) && p.data[p.pos] == '}' {
				p.setParamErr("trailing comma in object")
				return nil, false
			}
		case '}':
			p.pos++
			return node, true
		default:
			p.setParamErr("expected ',' or '}' in object")
			return nil, false
		}
	}
}

func objectMember(node *rawNode, key string) (*rawNode, bool) {
	if node == nil || node.kind != rawObject {
		return nil, false
	}
	for _, m := range node.obj {
		if m.key == key {
			return m.value, true
		}
	}
	return nil, false
}

// parseRawDocument parses the raw body into a token tree enforcing strict
// UTF-8, JSON syntax, string escapes/surrogates, control characters and
// duplicate keys at every object level. It returns the parsed root and applies
// the frozen request_id error precedence:
//
//	request_id token/duplicate/type/value errors > fatal syntax/parameter errors
//	> missing/non-string request_id > other parameter errors.
func parseRawDocument(body []byte) (*rawNode, error) {
	if len(body) == 0 {
		return nil, fmt.Errorf("%w: empty request body", ErrInvalidRequestID)
	}
	p := &rawParser{data: body}
	p.skipWS()
	if p.pos >= len(p.data) {
		return nil, fmt.Errorf("%w: empty request body", ErrInvalidRequestID)
	}
	var root *rawNode
	if p.data[p.pos] == '{' {
		var ok bool
		root, ok = p.parseObject(0, true, func(format string, args ...interface{}) {
			p.setParamErr(format, args...)
		})
		if !ok {
			p.fatal = true
		}
	} else {
		// Valid non-object JSON cannot contain a top-level request_id; syntax
		// errors remain INVALID_REQUEST_PARAM.
		var ok bool
		root, ok = p.parseValue(0, func(format string, args ...interface{}) {
			p.setParamErr(format, args...)
		})
		if !ok {
			p.fatal = true
		}
	}
	if !p.fatal && p.pos < len(p.data) {
		p.skipWS()
		if p.pos != len(p.data) {
			p.setParamErr("trailing data after json value")
			p.fatal = true
		}
	}

	if p.requestErr != nil {
		return nil, p.requestErr
	}
	if p.fatal && p.paramErr != nil {
		return nil, p.paramErr
	}
	if root == nil || root.kind != rawObject {
		return nil, fmt.Errorf("%w: top-level request_id is missing", ErrInvalidRequestID)
	}
	rid, ok := objectMember(root, "request_id")
	if !ok {
		return nil, fmt.Errorf("%w: request_id is missing", ErrInvalidRequestID)
	}
	if rid.kind != rawString {
		return nil, fmt.Errorf("%w: request_id must be a json string", ErrInvalidRequestID)
	}
	if err := ValidateRequestID(rid.str); err != nil {
		return nil, fmt.Errorf("%w: request_id value is invalid", ErrInvalidRequestID)
	}
	if p.paramErr != nil {
		return nil, p.paramErr
	}
	return root, nil
}

func validateRefID(name, value string) error {
	if value == "" {
		return fmt.Errorf("%w: %s is required", ErrInvalidRequestParam, name)
	}
	if len(value) > 64 {
		return fmt.Errorf("%w: %s is too long", ErrInvalidRequestParam, name)
	}
	if !utf8.ValidString(value) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidRequestParam, name)
	}
	for _, r := range value {
		if r <= 0x1F || r == 0x7F {
			return fmt.Errorf("%w: %s contains control characters", ErrInvalidRequestParam, name)
		}
	}
	return nil
}

func requiredStringField(root *rawNode, name string) (string, error) {
	v, ok := objectMember(root, name)
	if !ok {
		return "", fmt.Errorf("%w: %s is missing", ErrInvalidRequestParam, name)
	}
	if v.kind != rawString {
		return "", fmt.Errorf("%w: %s must be a json string", ErrInvalidRequestParam, name)
	}
	return v.str, nil
}

func optionalStringField(root *rawNode, name string) (string, error) {
	v, ok := objectMember(root, name)
	if !ok {
		return "", nil
	}
	if v.kind != rawString {
		return "", fmt.Errorf("%w: %s must be a json string", ErrInvalidRequestParam, name)
	}
	return v.str, nil
}

func emptyCompensateObject() *CompensateParams {
	return &CompensateParams{Kind: CompensateKindObject}
}

func convertCompensateNode(node *rawNode) (*CompensateParams, error) {
	if node == nil {
		return nil, fmt.Errorf("%w: compensate_params node is missing", ErrInvalidRequestParam)
	}
	switch node.kind {
	case rawNull:
		return &CompensateParams{Kind: CompensateKindNull}, nil
	case rawBool:
		return &CompensateParams{Kind: CompensateKindBoolean, Bool: node.boolV}, nil
	case rawString:
		return &CompensateParams{Kind: CompensateKindString, String: node.str}, nil
	case rawNumber:
		raw := node.numRaw
		if strings.ContainsAny(raw, ".eE") {
			return nil, fmt.Errorf("%w: compensate_params only supports int64 integers, got %s", ErrInvalidRequestParam, raw)
		}
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: compensate_params integer %s is out of int64 range", ErrInvalidRequestParam, raw)
		}
		return &CompensateParams{Kind: CompensateKindInteger, Int: v}, nil
	case rawArray:
		items := make([]*CompensateParams, 0, len(node.arr))
		for _, child := range node.arr {
			v, err := convertCompensateNode(child)
			if err != nil {
				return nil, err
			}
			items = append(items, v)
		}
		return &CompensateParams{Kind: CompensateKindArray, Array: items}, nil
	case rawObject:
		members := make([]CompensateParamMember, 0, len(node.obj))
		for _, m := range node.obj {
			v, err := convertCompensateNode(m.value)
			if err != nil {
				return nil, err
			}
			members = append(members, CompensateParamMember{Key: m.key, Value: v})
		}
		return &CompensateParams{Kind: CompensateKindObject, Object: members}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported compensate_params type", ErrInvalidRequestParam)
	}
}

// ParseCompensateParamsJSON parses a standalone JSON value into the validated
// compensate_params token tree using the same strict parser rules.
func ParseCompensateParamsJSON(raw []byte) (*CompensateParams, error) {
	p := &rawParser{data: raw}
	p.skipWS()
	node, ok := p.parseValue(0, func(format string, args ...interface{}) {
		p.setParamErr(format, args...)
	})
	if !ok {
		p.fatal = true
	}
	if !p.fatal {
		p.skipWS()
		if p.pos != len(p.data) {
			p.setParamErr("trailing data after compensate_params")
			p.fatal = true
		}
	}
	if p.requestErr != nil {
		return nil, p.requestErr
	}
	if p.paramErr != nil {
		return nil, p.paramErr
	}
	if node == nil {
		return nil, fmt.Errorf("%w: empty compensate_params", ErrInvalidRequestParam)
	}
	return convertCompensateNode(node)
}

// ParseAPIRequestRaw validates raw HTTP JSON body bytes according to 7.2.4 and
// extracts the typed request fields. It never mutates, trims, transcodes or
// normalizes the raw bytes/values. Error sentinels map to API error codes:
// ErrInvalidRequestID -> INVALID_REQUEST_ID (400),
// ErrInvalidRequestParam -> INVALID_REQUEST_PARAM (400).
func ParseAPIRequestRaw(body []byte, trigger TriggerType) (*ValidatedAPIRequest, error) {
	switch trigger {
	case TriggerManual, TriggerRetry, TriggerCompensate:
	default:
		return nil, fmt.Errorf("%w: API raw validation requires manual, retry or compensate trigger", ErrInvalidRequestParam)
	}
	root, err := parseRawDocument(body)
	if err != nil {
		return nil, err
	}
	req := &ValidatedAPIRequest{Trigger: trigger}

	// request_id has already been validated from the raw token; reuse the
	// decoded value (never a re-bound/struct value).
	ridNode, _ := objectMember(root, "request_id")
	req.RequestID = ridNode.str

	taskNode, ok := objectMember(root, "task_id")
	if !ok {
		return nil, fmt.Errorf("%w: task_id is missing", ErrInvalidRequestParam)
	}
	if taskNode.kind != rawString {
		return nil, fmt.Errorf("%w: task_id must be a json string", ErrInvalidRequestParam)
	}
	if err := ValidateTaskID(taskNode.str); err != nil {
		return nil, fmt.Errorf("%w: task_id is invalid", ErrInvalidRequestParam)
	}
	req.TaskID = taskNode.str

	reason, err := optionalStringField(root, "reason")
	if err != nil {
		return nil, err
	}
	req.Reason = reason

	switch trigger {
	case TriggerManual:
		// Manual requests only carry task_id/request_id (+ optional audit reason).
	case TriggerRetry:
		retryRoot, err := requiredStringField(root, "retry_of_root_execution_id")
		if err != nil {
			return nil, err
		}
		if err := validateRefID("retry_of_root_execution_id", retryRoot); err != nil {
			return nil, err
		}
		req.RetryOfRootExecutionID = retryRoot
		if node, ok := objectMember(root, "retry_of_node_execution_id"); ok {
			if node.kind != rawString {
				return nil, fmt.Errorf("%w: retry_of_node_execution_id must be a json string", ErrInvalidRequestParam)
			}
			if node.str != "" {
				if err := validateRefID("retry_of_node_execution_id", node.str); err != nil {
					return nil, err
				}
				req.RetryOfNodeExecutionID = node.str
				req.RetryKind = RetryKindNode
			}
		}
		if req.RetryKind == RetryKindNone {
			req.RetryKind = RetryKindRoot
		}
	case TriggerCompensate:
		compRoot, err := requiredStringField(root, "compensate_of_root_execution_id")
		if err != nil {
			return nil, err
		}
		if err := validateRefID("compensate_of_root_execution_id", compRoot); err != nil {
			return nil, err
		}
		req.CompensateOfRootExecutionID = compRoot
		paramsNode, ok := objectMember(root, "compensate_params")
		if !ok || paramsNode.kind == rawNull {
			req.CompensateParams = emptyCompensateObject()
		} else {
			params, err := convertCompensateNode(paramsNode)
			if err != nil {
				return nil, err
			}
			req.CompensateParams = params
		}
	}
	return req, nil
}

// ValidateAPIRequestBody is an alias for ParseAPIRequestRaw.
func ValidateAPIRequestBody(body []byte, trigger TriggerType) (*ValidatedAPIRequest, error) {
	return ParseAPIRequestRaw(body, trigger)
}

// ValidateCompensateParamsValue re-validates a programmatically supplied
// compensate_params tree (e.g. computed by service code) before it is used in
// the v1 digest. The tree must be constructed from validated tokens; this
// method enforces the v1 type contract and deterministic invariants.
func ValidateCompensateParamsValue(v *CompensateParams) error {
	if v == nil {
		return nil
	}
	switch v.Kind {
	case CompensateKindObject:
		seen := make(map[string]struct{}, len(v.Object))
		for _, m := range v.Object {
			if !utf8.ValidString(m.Key) {
				return fmt.Errorf("%w: compensate_params object key is not valid UTF-8", ErrInvalidRequestParam)
			}
			if _, dup := seen[m.Key]; dup {
				return fmt.Errorf("%w: duplicate compensate_params key %q", ErrInvalidRequestParam, m.Key)
			}
			seen[m.Key] = struct{}{}
			if m.Value == nil {
				return fmt.Errorf("%w: compensate_params object value is nil", ErrInvalidRequestParam)
			}
			if err := ValidateCompensateParamsValue(m.Value); err != nil {
				return err
			}
		}
	case CompensateKindArray:
		for _, item := range v.Array {
			if item == nil {
				return fmt.Errorf("%w: compensate_params array element is nil", ErrInvalidRequestParam)
			}
			if err := ValidateCompensateParamsValue(item); err != nil {
				return err
			}
		}
	case CompensateKindString:
		// utf8.ValidString rejects invalid byte sequences (which the parser
		// would otherwise have to replace with U+FFFD); an explicitly encoded
		// U+FFFD scalar remains a valid Unicode value and is preserved as-is.
		if !utf8.ValidString(v.String) {
			return fmt.Errorf("%w: compensate_params string is not valid UTF-8", ErrInvalidRequestParam)
		}
	case CompensateKindBoolean, CompensateKindInteger, CompensateKindNull:
	default:
		return fmt.Errorf("%w: unsupported compensate_params kind %q", ErrInvalidRequestParam, v.Kind)
	}
	return nil
}

// CompensateParamsFromJSON parses compact JSON for compensate_params. It is a
// helper for tests and programmatic callers; never use encoding/json maps.
func CompensateParamsFromJSON(raw string) (*CompensateParams, error) {
	return ParseCompensateParamsJSON([]byte(raw))
}

// ValidateJSONNumberLexeme reports whether raw is a v1-valid integer lexeme and
// returns its int64 value. It is exported for canonical encoder tests.
func ValidateJSONNumberLexeme(raw string) (int64, error) {
	if !validateJSONNumber(raw) {
		return 0, fmt.Errorf("%w: invalid JSON number %q", ErrInvalidRequestParam, raw)
	}
	if strings.ContainsAny(raw, ".eE") {
		return 0, fmt.Errorf("%w: only int64 integer numbers are supported", ErrInvalidRequestParam)
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: number %q is out of int64 range", ErrInvalidRequestParam, raw)
	}
	return v, nil
}

// DecodeRawJSONValue is a small helper that validates that raw is a single
// valid UTF-8 JSON value (used for snapshot taskData checks).
func DecodeRawJSONValue(raw []byte) (interface{}, error) {
	if !utf8.Valid(raw) {
		return nil, fmt.Errorf("invalid utf-8")
	}
	var v interface{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var trailing interface{}
	if err := dec.Decode(&trailing); err == nil {
		return nil, fmt.Errorf("trailing data")
	}
	return v, nil
}
