package execution

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// SnapshotSchemaVersion is the only config_json schema understood by this
	// binary. Any other value fails closed with ErrSnapshotIncompatible.
	SnapshotSchemaVersion = 1

	snapshotSelectSQL = "SELECT snapshot_id, root_execution_id, task_id, task_version, " +
		"node_versions_json, config_json, source_snapshot_id, created_at " +
		"FROM crocodile_execution_snapshot"
)

// SnapshotNodeConfig is the frozen execution-relevant definition of one task
// node inside a Root execution snapshot. It is a deep copy: later task changes
// never alter a persisted snapshot.
type SnapshotNodeConfig struct {
	NodePath          string          `json:"node_path"`
	Role              NodeRole        `json:"role"`
	TaskID            string          `json:"task_id"`
	TaskVersion       int64           `json:"task_version"`
	Name              string          `json:"name"`
	TaskType          int             `json:"task_type"`
	TaskData          json.RawMessage `json:"task_data"`
	Run               bool            `json:"run"`
	ParentTaskIds     []string        `json:"parent_task_ids"`
	ParentRunParallel bool            `json:"parent_run_parallel"`
	ChildTaskIds      []string        `json:"child_task_ids"`
	ChildRunParallel  bool            `json:"child_run_parallel"`
	Timeout           int             `json:"timeout"`
	AlarmUserIds      []string        `json:"alarm_user_ids"`
	RoutePolicy       int             `json:"route_policy"`
	ExpectCode        int             `json:"expect_code"`
	ExpectContent     string          `json:"expect_content"`
	AlarmStatus       int             `json:"alarm_status"`
	HostGroupID       string          `json:"host_group_id"`
	Remark            string          `json:"remark"`
}

// SnapshotConfig is the full, immutable task tree configuration stored in
// crocodile_execution_snapshot.config_json. Nodes holds a single level:
// parent nodes in parentTaskIds order, the master task, then child nodes in
// childTaskIds order. Tree traversal is never recursive.
type SnapshotConfig struct {
	SchemaVersion     int                  `json:"schema_version"`
	RootTaskID        string               `json:"root_task_id"`
	RootTaskVersion   int64                `json:"root_task_version"`
	ConcurrencyPolicy ConcurrencyPolicy    `json:"concurrency_policy"`
	RootNodePath      string               `json:"root_node_path"`
	Nodes             []SnapshotNodeConfig `json:"nodes"`
}

// ExecutionSnapshot mirrors crocodile_execution_snapshot.
type ExecutionSnapshot struct {
	SnapshotID       string
	RootExecutionID  string
	TaskID           string
	TaskVersion      int64
	NodeVersions     map[string]int64
	ConfigJSON       []byte
	SourceSnapshotID string
	CreatedAt        int64
}

// DecodeSnapshotConfig parses and validates the frozen config JSON.
func (s *ExecutionSnapshot) DecodeSnapshotConfig() (*SnapshotConfig, error) {
	if s == nil {
		return nil, ErrSnapshotInvalid
	}
	cfg, err := ParseSnapshotConfig(s.ConfigJSON)
	if err != nil {
		return nil, err
	}
	if err := ValidateSnapshotIntegrity(s, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// NewUUIDv4 returns a lowercase RFC 4122 version 4 UUID using crypto/rand.
func NewUUIDv4() (string, error) {
	var b [16]byte
	if _, err := io.ReadFull(rand.Reader, b[:]); err != nil {
		return "", fmt.Errorf("execution: generate uuid: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// MasterNodePath returns the frozen master node path.
func MasterNodePath(taskID string) string { return "master/" + taskID }

// ParentNodePath returns the frozen parent node path for a 0-based index.
func ParentNodePath(index int, taskID string) string {
	return "parent/" + strconv.Itoa(index) + "/" + taskID
}

// ChildNodePath returns the frozen child node path for a 0-based index.
func ChildNodePath(index int, taskID string) string {
	return "child/" + strconv.Itoa(index) + "/" + taskID
}

// ComputeNodeExecutionID derives the deterministic NodeExecutionID defined in
// section 7.3: "N-" + hex(SHA-256("node/v1|RootID|NodePath|TaskID|NodeRetrySeq"))[:40].
// Callers must only pass validated TaskIDs and non-negative retry sequences.
func ComputeNodeExecutionID(rootExecutionID, nodePath, taskID string, nodeRetrySeq int) string {
	input := "node/v1|" + rootExecutionID + "|" + nodePath + "|" + taskID + "|" + strconv.Itoa(nodeRetrySeq)
	sum := sha256.Sum256([]byte(input))
	return "N-" + hex.EncodeToString(sum[:])[:40]
}

func normalizeSnapshotPolicy(policy ConcurrencyPolicy) (ConcurrencyPolicy, error) {
	if policy == "" {
		return PolicySkip, nil
	}
	switch policy {
	case PolicySkip, PolicyQueue, PolicyAllow:
		return policy, nil
	default:
		return "", fmt.Errorf("%w: unknown concurrency policy %q", ErrSnapshotInvalid, policy)
	}
}

// ValidateSnapshotConfig checks structural completeness, path uniqueness and
// internal consistency of a snapshot config.
func ValidateSnapshotConfig(cfg *SnapshotConfig) error {
	if cfg == nil {
		return fmt.Errorf("%w: nil config", ErrSnapshotInvalid)
	}
	if cfg.SchemaVersion != SnapshotSchemaVersion {
		return fmt.Errorf("%w: schema_version=%d", ErrSnapshotIncompatible, cfg.SchemaVersion)
	}
	if err := ValidateTaskID(cfg.RootTaskID); err != nil {
		return fmt.Errorf("%w: root task id: %v", ErrSnapshotInvalid, err)
	}
	if cfg.RootTaskVersion < 1 {
		return fmt.Errorf("%w: root task version must be >= 1", ErrSnapshotInvalid)
	}
	policy, err := normalizeSnapshotPolicy(cfg.ConcurrencyPolicy)
	if err != nil {
		return err
	}
	cfg.ConcurrencyPolicy = policy
	if cfg.RootNodePath != MasterNodePath(cfg.RootTaskID) {
		return fmt.Errorf("%w: root node path mismatch", ErrSnapshotInvalid)
	}
	if len(cfg.Nodes) == 0 {
		return fmt.Errorf("%w: snapshot has no nodes", ErrSnapshotIncomplete)
	}

	versions := make(map[string]int64, len(cfg.Nodes))
	seenPaths := make(map[string]struct{}, len(cfg.Nodes))
	masterCount := 0
	var parentNodes, childNodes []SnapshotNodeConfig
	for i := range cfg.Nodes {
		n := &cfg.Nodes[i]
		if err := ValidateTaskID(n.TaskID); err != nil {
			return fmt.Errorf("%w: node task id %q: %v", ErrSnapshotInvalid, n.TaskID, err)
		}
		if n.TaskVersion < 1 {
			return fmt.Errorf("%w: node %s version must be >= 1", ErrSnapshotInvalid, n.NodePath)
		}
		if err := validateNodePath(n.NodePath, n.Role, n.TaskID); err != nil {
			return err
		}
		if _, dup := seenPaths[n.NodePath]; dup {
			return fmt.Errorf("%w: duplicate node path %s", ErrSnapshotInvalid, n.NodePath)
		}
		seenPaths[n.NodePath] = struct{}{}
		if !json.Valid(n.TaskData) {
			return fmt.Errorf("%w: node %s task_data is not valid JSON", ErrSnapshotInvalid, n.NodePath)
		}
		for _, id := range n.ParentTaskIds {
			if err := ValidateTaskID(id); err != nil {
				return fmt.Errorf("%w: node %s invalid parent task id %q", ErrSnapshotInvalid, n.NodePath, id)
			}
		}
		for _, id := range n.ChildTaskIds {
			if err := ValidateTaskID(id); err != nil {
				return fmt.Errorf("%w: node %s invalid child task id %q", ErrSnapshotInvalid, n.NodePath, id)
			}
		}
		if prev, ok := versions[n.TaskID]; ok && prev != n.TaskVersion {
			return fmt.Errorf("%w: task %s has conflicting versions %d and %d", ErrSnapshotInvalid, n.TaskID, prev, n.TaskVersion)
		}
		versions[n.TaskID] = n.TaskVersion
		switch n.Role {
		case NodeRoleMaster:
			masterCount++
			if n.NodePath != cfg.RootNodePath || n.TaskID != cfg.RootTaskID {
				return fmt.Errorf("%w: master node does not match root task", ErrSnapshotInvalid)
			}
			if n.TaskVersion != cfg.RootTaskVersion {
				return fmt.Errorf("%w: master task version mismatch", ErrSnapshotInvalid)
			}
		case NodeRoleParent:
			parentNodes = append(parentNodes, *n)
		case NodeRoleChild:
			childNodes = append(childNodes, *n)
		default:
			return fmt.Errorf("%w: unknown node role %q", ErrSnapshotInvalid, n.Role)
		}
	}
	if masterCount != 1 {
		return fmt.Errorf("%w: snapshot must contain exactly one master node", ErrSnapshotIncomplete)
	}

	var master *SnapshotNodeConfig
	for i := range cfg.Nodes {
		if cfg.Nodes[i].Role == NodeRoleMaster {
			master = &cfg.Nodes[i]
			break
		}
	}
	if err := validateTreeLinks(master, parentNodes, childNodes); err != nil {
		return err
	}
	return nil
}

func validateNodePath(path string, role NodeRole, taskID string) error {
	switch role {
	case NodeRoleMaster:
		if path != MasterNodePath(taskID) {
			return fmt.Errorf("%w: master node path %q does not match task %s", ErrSnapshotInvalid, path, taskID)
		}
	case NodeRoleParent, NodeRoleChild:
		prefix := string(role) + "/"
		if !strings.HasPrefix(path, prefix) {
			return fmt.Errorf("%w: node path %q has wrong role prefix", ErrSnapshotInvalid, path)
		}
		rest := strings.TrimPrefix(path, prefix)
		idxStr, id, ok := strings.Cut(rest, "/")
		if !ok || id != taskID {
			return fmt.Errorf("%w: node path %q does not match task %s", ErrSnapshotInvalid, path, taskID)
		}
		idx, err := strconv.Atoi(idxStr)
		if err != nil || idx < 0 || strconv.Itoa(idx) != idxStr {
			return fmt.Errorf("%w: node path %q has invalid index", ErrSnapshotInvalid, path)
		}
	default:
		return fmt.Errorf("%w: unknown node role %q", ErrSnapshotInvalid, role)
	}
	return nil
}

func validateTreeLinks(master *SnapshotNodeConfig, parents, children []SnapshotNodeConfig) error {
	if master == nil {
		return fmt.Errorf("%w: master node missing", ErrSnapshotIncomplete)
	}
	if len(master.ParentTaskIds) != len(parents) {
		return fmt.Errorf("%w: master parent count %d does not match parent nodes %d", ErrSnapshotInvalid, len(master.ParentTaskIds), len(parents))
	}
	for i, id := range master.ParentTaskIds {
		if parents[i].TaskID != id {
			return fmt.Errorf("%w: parent node %d task %s does not match master parent list", ErrSnapshotInvalid, i, parents[i].TaskID)
		}
	}
	if len(master.ChildTaskIds) != len(children) {
		return fmt.Errorf("%w: master child count %d does not match child nodes %d", ErrSnapshotInvalid, len(master.ChildTaskIds), len(children))
	}
	for i, id := range master.ChildTaskIds {
		if children[i].TaskID != id {
			return fmt.Errorf("%w: child node %d task %s does not match master child list", ErrSnapshotInvalid, i, children[i].TaskID)
		}
	}
	return nil
}

// marshalSnapshotConfig validates cfg and returns the exact bytes persisted in
// config_json as well as the node_versions_json payload.
func marshalSnapshotConfig(cfg *SnapshotConfig) (configJSON []byte, nodeVersions map[string]int64, err error) {
	if err := ValidateSnapshotConfig(cfg); err != nil {
		return nil, nil, err
	}
	nodeVersions = make(map[string]int64, len(cfg.Nodes))
	for _, n := range cfg.Nodes {
		nodeVersions[n.TaskID] = n.TaskVersion
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: marshal snapshot config: %v", ErrSnapshotInvalid, err)
	}
	if !utf8.Valid(data) {
		return nil, nil, fmt.Errorf("%w: snapshot config is not valid UTF-8", ErrSnapshotInvalid)
	}
	return data, nodeVersions, nil
}

// ParseSnapshotConfig strictly decodes and validates config_json. Unknown
// fields, trailing data and unsupported schema versions all fail closed.
func ParseSnapshotConfig(configJSON []byte) (*SnapshotConfig, error) {
	if len(configJSON) == 0 {
		return nil, fmt.Errorf("%w: empty config_json", ErrSnapshotInvalid)
	}
	if !utf8.Valid(configJSON) {
		return nil, fmt.Errorf("%w: config_json is not valid UTF-8", ErrSnapshotInvalid)
	}
	dec := json.NewDecoder(bytes.NewReader(configJSON))
	dec.DisallowUnknownFields()
	var cfg SnapshotConfig
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("%w: decode config_json: %v", ErrSnapshotInvalid, err)
	}
	var trailing interface{}
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing data after config_json", ErrSnapshotInvalid)
	}
	if err := ValidateSnapshotConfig(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// ValidateSnapshotIntegrity cross-checks the row columns against its config.
func ValidateSnapshotIntegrity(s *ExecutionSnapshot, cfg *SnapshotConfig) error {
	if s == nil || cfg == nil {
		return ErrSnapshotInvalid
	}
	if s.SnapshotID == "" || s.RootExecutionID == "" {
		return fmt.Errorf("%w: snapshot identity missing", ErrSnapshotInvalid)
	}
	if s.TaskID != cfg.RootTaskID {
		return fmt.Errorf("%w: snapshot task_id %s != config root %s", ErrSnapshotInvalid, s.TaskID, cfg.RootTaskID)
	}
	if s.TaskVersion != cfg.RootTaskVersion {
		return fmt.Errorf("%w: snapshot task_version %d != config root version %d", ErrSnapshotInvalid, s.TaskVersion, cfg.RootTaskVersion)
	}
	if len(s.NodeVersions) == 0 {
		return fmt.Errorf("%w: node_versions is empty", ErrSnapshotInvalid)
	}
	expected := make(map[string]int64, len(cfg.Nodes))
	for _, n := range cfg.Nodes {
		expected[n.TaskID] = n.TaskVersion
	}
	if len(s.NodeVersions) != len(expected) {
		return fmt.Errorf("%w: node_versions entry count mismatch", ErrSnapshotInvalid)
	}
	for id, ver := range expected {
		if got, ok := s.NodeVersions[id]; !ok || got != ver {
			return fmt.Errorf("%w: node_versions mismatch for task %s", ErrSnapshotInvalid, id)
		}
	}
	return nil
}

func validateSnapshotForInsert(s *ExecutionSnapshot, cfg *SnapshotConfig) error {
	if s == nil {
		return ErrSnapshotInvalid
	}
	if s.SnapshotID == "" || len(s.SnapshotID) > 64 {
		return fmt.Errorf("%w: invalid snapshot_id", ErrSnapshotInvalid)
	}
	if s.RootExecutionID == "" || len(s.RootExecutionID) > 64 {
		return fmt.Errorf("%w: invalid root_execution_id", ErrSnapshotInvalid)
	}
	if err := ValidateTaskID(s.TaskID); err != nil {
		return fmt.Errorf("%w: %v", ErrSnapshotInvalid, err)
	}
	if s.TaskVersion < 1 {
		return fmt.Errorf("%w: task_version must be >= 1", ErrSnapshotInvalid)
	}
	if len(s.SourceSnapshotID) > 64 {
		return fmt.Errorf("%w: invalid source_snapshot_id", ErrSnapshotInvalid)
	}
	if s.CreatedAt <= 0 {
		return fmt.Errorf("%w: created_at must be positive", ErrSnapshotInvalid)
	}
	if len(s.ConfigJSON) == 0 {
		return fmt.Errorf("%w: config_json is empty", ErrSnapshotInvalid)
	}
	if cfg == nil {
		parsed, err := ParseSnapshotConfig(s.ConfigJSON)
		if err != nil {
			return err
		}
		cfg = parsed
	}
	return ValidateSnapshotIntegrity(s, cfg)
}

// ExecutionSnapshotRepository persists immutable task definition snapshots.
type ExecutionSnapshotRepository interface {
	InsertTx(ctx context.Context, tx *sql.Tx, snap *ExecutionSnapshot, cfg *SnapshotConfig) error
	Get(ctx context.Context, snapshotID string) (*ExecutionSnapshot, error)
	GetTx(ctx context.Context, tx *sql.Tx, snapshotID string, forUpdate bool) (*ExecutionSnapshot, error)
	GetByRootID(ctx context.Context, rootExecutionID string) (*ExecutionSnapshot, error)
	GetByRootIDTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, forUpdate bool) (*ExecutionSnapshot, error)
}

// MySQLExecutionSnapshotRepo is the MySQL primary snapshot implementation.
type MySQLExecutionSnapshotRepo struct{}

// NewMySQLExecutionSnapshotRepo creates a snapshot repository.
func NewMySQLExecutionSnapshotRepo() *MySQLExecutionSnapshotRepo {
	return &MySQLExecutionSnapshotRepo{}
}

func classifySnapshotDuplicate(err error) error {
	msg, dup := isDuplicateKey(err)
	if !dup {
		return nil
	}
	if strings.Contains(msg, "uk_snapshot_root") || strings.Contains(msg, "primary") ||
		strings.Contains(msg, "snapshot_id") {
		return ErrSnapshotConflict
	}
	return ErrSnapshotConflict
}

// InsertTx inserts a snapshot in the caller's master transaction. The
// configured cfg must describe the same frozen config as snap.ConfigJSON.
// Existing rows are never updated; duplicate keys fail closed.
func (r *MySQLExecutionSnapshotRepo) InsertTx(ctx context.Context, tx *sql.Tx, snap *ExecutionSnapshot, cfg *SnapshotConfig) error {
	if err := validateSnapshotForInsert(snap, cfg); err != nil {
		return err
	}
	if snap.NodeVersions == nil {
		return fmt.Errorf("%w: node_versions is nil", ErrSnapshotInvalid)
	}
	nodeVersionsJSON, err := json.Marshal(snap.NodeVersions)
	if err != nil {
		return fmt.Errorf("%w: marshal node_versions: %v", ErrSnapshotInvalid, err)
	}
	_, err = tx.ExecContext(ctx,
		"INSERT INTO crocodile_execution_snapshot "+
			"(snapshot_id, root_execution_id, task_id, task_version, node_versions_json, config_json, source_snapshot_id, created_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		snap.SnapshotID, snap.RootExecutionID, snap.TaskID, snap.TaskVersion,
		string(nodeVersionsJSON), snap.ConfigJSON, snap.SourceSnapshotID, snap.CreatedAt)
	if err != nil {
		if classified := classifySnapshotDuplicate(err); classified != nil {
			return classified
		}
		return storeUnavailable("insert execution snapshot", err)
	}
	return nil
}

// Get reads and validates a snapshot from the writable primary.
func (r *MySQLExecutionSnapshotRepo) Get(ctx context.Context, snapshotID string) (*ExecutionSnapshot, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return getSnapshotTx(ctx, conn, snapshotSelectSQL+" WHERE snapshot_id = ?", snapshotID)
}

// GetTx reads a snapshot inside the caller's transaction.
func (r *MySQLExecutionSnapshotRepo) GetTx(ctx context.Context, tx *sql.Tx, snapshotID string, forUpdate bool) (*ExecutionSnapshot, error) {
	query := snapshotSelectSQL + " WHERE snapshot_id = ?"
	if forUpdate {
		query += " FOR UPDATE"
	}
	return getSnapshotTx(ctx, tx, query, snapshotID)
}

// GetByRootID reads the unique snapshot belonging to a Root execution.
func (r *MySQLExecutionSnapshotRepo) GetByRootID(ctx context.Context, rootExecutionID string) (*ExecutionSnapshot, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return getSnapshotTx(ctx, conn, snapshotSelectSQL+" WHERE root_execution_id = ?", rootExecutionID)
}

// GetByRootIDTx reads the snapshot for a Root inside the caller's transaction.
func (r *MySQLExecutionSnapshotRepo) GetByRootIDTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, forUpdate bool) (*ExecutionSnapshot, error) {
	query := snapshotSelectSQL + " WHERE root_execution_id = ?"
	if forUpdate {
		query += " FOR UPDATE"
	}
	return getSnapshotTx(ctx, tx, query, rootExecutionID)
}

func getSnapshotTx(ctx context.Context, q rowQuerier, query, arg string) (*ExecutionSnapshot, error) {
	var (
		snap             ExecutionSnapshot
		nodeVersionsJSON []byte
		configJSON       []byte
	)
	err := q.QueryRowContext(ctx, query, arg).Scan(
		&snap.SnapshotID, &snap.RootExecutionID, &snap.TaskID, &snap.TaskVersion,
		&nodeVersionsJSON, &configJSON, &snap.SourceSnapshotID, &snap.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, ErrSnapshotNotFound
	}
	if err != nil {
		return nil, storeUnavailable("select execution snapshot", err)
	}
	if err := decodeNodeVersions(nodeVersionsJSON, &snap); err != nil {
		return nil, err
	}
	snap.ConfigJSON = configJSON
	if _, err := snap.DecodeSnapshotConfig(); err != nil {
		return nil, err
	}
	return &snap, nil
}

func decodeNodeVersions(raw []byte, snap *ExecutionSnapshot) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: node_versions_json is empty", ErrSnapshotInvalid)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var versions map[string]int64
	if err := dec.Decode(&versions); err != nil {
		return fmt.Errorf("%w: decode node_versions_json: %v", ErrSnapshotInvalid, err)
	}
	var trailing interface{}
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("%w: trailing data in node_versions_json", ErrSnapshotInvalid)
	}
	if len(versions) == 0 {
		return fmt.Errorf("%w: node_versions_json is empty object", ErrSnapshotInvalid)
	}
	for id, ver := range versions {
		if err := ValidateTaskID(id); err != nil {
			return fmt.Errorf("%w: node_versions_json has invalid task id %q", ErrSnapshotInvalid, id)
		}
		if ver < 1 {
			return fmt.Errorf("%w: node_versions_json has invalid version for %s", ErrSnapshotInvalid, id)
		}
	}
	snap.NodeVersions = versions
	return nil
}

type taskTreeRow struct {
	ID                string
	Name              string
	TaskType          int
	TaskData          sql.NullString
	Run               bool
	ParentTaskIds     sql.NullString
	ParentRunParallel bool
	ChildTaskIds      sql.NullString
	ChildRunParallel  bool
	Timeout           int
	AlarmUserIds      string
	RoutePolicy       int
	ExpectCode        int
	ExpectContent     sql.NullString
	AlarmStatus       int
	HostGroupID       string
	Remark            string
	Version           int64
}

const selectTaskTreeRowSQL = "SELECT id, name, taskType, taskData, run, parentTaskIds, parentRunParallel, " +
	"childTaskIds, childRunParallel, timeout, alarmUserIds, routePolicy, expectCode, expectContent, " +
	"alarmStatus, hostGroupID, remark, version FROM crocodile_task WHERE id = ?"

func readTaskTreeRowTx(ctx context.Context, tx *sql.Tx, taskID string) (*taskTreeRow, error) {
	var row taskTreeRow
	err := tx.QueryRowContext(ctx, selectTaskTreeRowSQL, taskID).Scan(
		&row.ID, &row.Name, &row.TaskType, &row.TaskData, &row.Run,
		&row.ParentTaskIds, &row.ParentRunParallel, &row.ChildTaskIds, &row.ChildRunParallel,
		&row.Timeout, &row.AlarmUserIds, &row.RoutePolicy, &row.ExpectCode, &row.ExpectContent,
		&row.AlarmStatus, &row.HostGroupID, &row.Remark, &row.Version)
	if err == sql.ErrNoRows {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, storeUnavailable("select task for snapshot", err)
	}
	if err := ValidateTaskID(row.ID); err != nil {
		return nil, fmt.Errorf("%w: persisted task id %q is invalid", ErrSnapshotIncomplete, row.ID)
	}
	if row.Version < 1 {
		return nil, fmt.Errorf("%w: task %s has invalid version %d", ErrSnapshotIncomplete, row.ID, row.Version)
	}
	if !row.TaskData.Valid || strings.TrimSpace(row.TaskData.String) == "" {
		row.TaskData = sql.NullString{String: "null", Valid: true}
	}
	if !json.Valid([]byte(row.TaskData.String)) {
		return nil, fmt.Errorf("%w: task %s taskData is not valid JSON", ErrSnapshotIncomplete, row.ID)
	}
	return &row, nil
}

func splitTaskIDList(raw sql.NullString) ([]string, error) {
	if !raw.Valid || raw.String == "" {
		return nil, nil
	}
	parts := strings.Split(raw.String, ",")
	ids := make([]string, 0, len(parts))
	for _, part := range parts {
		if err := ValidateTaskID(part); err != nil {
			return nil, fmt.Errorf("%w: invalid task reference %q", ErrSnapshotIncomplete, part)
		}
		ids = append(ids, part)
	}
	return ids, nil
}

func snapshotNodeFromRow(path string, role NodeRole, row *taskTreeRow, parents, children []string) SnapshotNodeConfig {
	data := json.RawMessage("null")
	if row.TaskData.Valid {
		data = append(json.RawMessage(nil), row.TaskData.String...)
	}
	alarmUsers := make([]string, 0)
	if row.AlarmUserIds != "" {
		alarmUsers = append(alarmUsers, strings.Split(row.AlarmUserIds, ",")...)
	}
	expectContent := ""
	if row.ExpectContent.Valid {
		expectContent = row.ExpectContent.String
	}
	return SnapshotNodeConfig{
		NodePath:          path,
		Role:              role,
		TaskID:            row.ID,
		TaskVersion:       row.Version,
		Name:              row.Name,
		TaskType:          row.TaskType,
		TaskData:          data,
		Run:               row.Run,
		ParentTaskIds:     append([]string{}, parents...),
		ParentRunParallel: row.ParentRunParallel,
		ChildTaskIds:      append([]string{}, children...),
		ChildRunParallel:  row.ChildRunParallel,
		Timeout:           row.Timeout,
		AlarmUserIds:      alarmUsers,
		RoutePolicy:       row.RoutePolicy,
		ExpectCode:        row.ExpectCode,
		ExpectContent:     expectContent,
		AlarmStatus:       row.AlarmStatus,
		HostGroupID:       row.HostGroupID,
		Remark:            row.Remark,
	}
}

// BuildSnapshotConfigFromTaskTreeTx reads the root task and its single-level
// parent/child tasks using non-locking consistent reads inside tx and returns a
// frozen snapshot config. Missing root returns ErrTaskNotFound; missing or
// illegal tree references return ErrSnapshotIncomplete.
func BuildSnapshotConfigFromTaskTreeTx(ctx context.Context, tx *sql.Tx, rootTaskID string, policy ConcurrencyPolicy) (*SnapshotConfig, error) {
	if err := ValidateTaskID(rootTaskID); err != nil {
		return nil, err
	}
	policy, err := normalizeSnapshotPolicy(policy)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequestParam, err)
	}
	root, err := readTaskTreeRowTx(ctx, tx, rootTaskID)
	if err != nil {
		return nil, err
	}
	rootParents, err := splitTaskIDList(root.ParentTaskIds)
	if err != nil {
		return nil, err
	}
	rootChildren, err := splitTaskIDList(root.ChildTaskIds)
	if err != nil {
		return nil, err
	}

	cfg := &SnapshotConfig{
		SchemaVersion:     SnapshotSchemaVersion,
		RootTaskID:        rootTaskID,
		RootTaskVersion:   root.Version,
		ConcurrencyPolicy: policy,
		RootNodePath:      MasterNodePath(rootTaskID),
	}
	cfg.Nodes = make([]SnapshotNodeConfig, 0, len(rootParents)+1+len(rootChildren))
	for i, parentID := range rootParents {
		row, err := readTaskTreeRowTx(ctx, tx, parentID)
		if err != nil {
			if errors.Is(err, ErrTaskNotFound) {
				return nil, fmt.Errorf("%w: parent task %s is missing", ErrSnapshotIncomplete, parentID)
			}
			return nil, err
		}
		parents, err := splitTaskIDList(row.ParentTaskIds)
		if err != nil {
			return nil, err
		}
		children, err := splitTaskIDList(row.ChildTaskIds)
		if err != nil {
			return nil, err
		}
		cfg.Nodes = append(cfg.Nodes, snapshotNodeFromRow(ParentNodePath(i, parentID), NodeRoleParent, row, parents, children))
	}
	cfg.Nodes = append(cfg.Nodes, snapshotNodeFromRow(MasterNodePath(rootTaskID), NodeRoleMaster, root, rootParents, rootChildren))
	for i, childID := range rootChildren {
		row, err := readTaskTreeRowTx(ctx, tx, childID)
		if err != nil {
			if errors.Is(err, ErrTaskNotFound) {
				return nil, fmt.Errorf("%w: child task %s is missing", ErrSnapshotIncomplete, childID)
			}
			return nil, err
		}
		parents, err := splitTaskIDList(row.ParentTaskIds)
		if err != nil {
			return nil, err
		}
		children, err := splitTaskIDList(row.ChildTaskIds)
		if err != nil {
			return nil, err
		}
		cfg.Nodes = append(cfg.Nodes, snapshotNodeFromRow(ChildNodePath(i, childID), NodeRoleChild, row, parents, children))
	}
	if err := ValidateSnapshotConfig(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// NewUnsavedSnapshot builds an immutable snapshot value from a frozen config
// for insertion inside the Root creation transaction.
func NewUnsavedSnapshot(rootExecutionID, snapshotID, sourceSnapshotID string, now int64, cfg *SnapshotConfig) (*ExecutionSnapshot, error) {
	configJSON, nodeVersions, err := marshalSnapshotConfig(cfg)
	if err != nil {
		return nil, err
	}
	if now <= 0 {
		now = time.Now().Unix()
	}
	snap := &ExecutionSnapshot{
		SnapshotID:       snapshotID,
		RootExecutionID:  rootExecutionID,
		TaskID:           cfg.RootTaskID,
		TaskVersion:      cfg.RootTaskVersion,
		NodeVersions:     nodeVersions,
		ConfigJSON:       configJSON,
		SourceSnapshotID: sourceSnapshotID,
		CreatedAt:        now,
	}
	if err := validateSnapshotForInsert(snap, cfg); err != nil {
		return nil, err
	}
	return snap, nil
}
