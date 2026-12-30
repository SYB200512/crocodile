package execution

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func testSnapshotConfig(t *testing.T, policy ConcurrencyPolicy) *SnapshotConfig {
	t.Helper()
	return &SnapshotConfig{
		SchemaVersion:     SnapshotSchemaVersion,
		RootTaskID:        "100",
		RootTaskVersion:   3,
		ConcurrencyPolicy: policy,
		RootNodePath:      MasterNodePath("100"),
		Nodes: []SnapshotNodeConfig{
			{
				NodePath:      ParentNodePath(0, "90"),
				Role:          NodeRoleParent,
				TaskID:        "90",
				TaskVersion:   2,
				Name:          "parent",
				TaskType:      1,
				TaskData:      json.RawMessage(`{"command":"echo parent"}`),
				Run:           true,
				ParentTaskIds: []string{},
				ChildTaskIds:  []string{},
				Timeout:       10,
				AlarmUserIds:  []string{"u1"},
				RoutePolicy:   1,
				HostGroupID:   "hg1",
			},
			{
				NodePath:      MasterNodePath("100"),
				Role:          NodeRoleMaster,
				TaskID:        "100",
				TaskVersion:   3,
				Name:          "master",
				TaskType:      2,
				TaskData:      json.RawMessage(`{"url":"http://example"}`),
				Run:           true,
				ParentTaskIds: []string{"90"},
				ChildTaskIds:  []string{"200"},
				Timeout:       30,
				AlarmUserIds:  []string{},
				RoutePolicy:   2,
				HostGroupID:   "hg2",
				Remark:        "root",
			},
			{
				NodePath:      ChildNodePath(0, "200"),
				Role:          NodeRoleChild,
				TaskID:        "200",
				TaskVersion:   1,
				Name:          "child",
				TaskType:      3,
				TaskData:      json.RawMessage(`null`),
				Run:           false,
				ParentTaskIds: []string{},
				ChildTaskIds:  []string{},
				Timeout:       5,
				AlarmUserIds:  []string{},
				RoutePolicy:   1,
				HostGroupID:   "hg1",
			},
		},
	}
}

func TestSnapshotMarshalParseRoundTripAndImmutability(t *testing.T) {
	cfg := testSnapshotConfig(t, PolicyQueue)
	snap, err := NewUnsavedSnapshot("R-abc", "snap-1", "", 1700000000, cfg)
	if err != nil {
		t.Fatalf("NewUnsavedSnapshot() error = %v", err)
	}
	if snap.TaskID != "100" || snap.TaskVersion != 3 || snap.SourceSnapshotID != "" {
		t.Fatalf("snapshot metadata = %+v", snap)
	}
	if len(snap.NodeVersions) != 3 || snap.NodeVersions["90"] != 2 || snap.NodeVersions["100"] != 3 || snap.NodeVersions["200"] != 1 {
		t.Fatalf("node versions = %+v", snap.NodeVersions)
	}
	// Mutating the source config memory afterwards must not alter frozen bytes.
	cfg.RootTaskVersion = 99
	cfg.Nodes[1].TaskVersion = 99
	cfg.Nodes[1].TaskData[0] = 'X'

	parsed, err := snap.DecodeSnapshotConfig()
	if err != nil {
		t.Fatalf("DecodeSnapshotConfig() error = %v", err)
	}
	if parsed.RootTaskVersion != 3 || parsed.Nodes[1].TaskVersion != 3 {
		t.Fatalf("frozen config was mutated: %+v", parsed)
	}
	if string(parsed.Nodes[1].TaskData) != `{"url":"http://example"}` {
		t.Fatalf("frozen task data mutated: %s", parsed.Nodes[1].TaskData)
	}
	if len(parsed.Nodes) != 3 || parsed.Nodes[0].Role != NodeRoleParent || parsed.Nodes[1].Role != NodeRoleMaster || parsed.Nodes[2].Role != NodeRoleChild {
		t.Fatalf("node order changed: %+v", parsed.Nodes)
	}
	if parsed.Nodes[1].NodePath != "master/100" || parsed.Nodes[0].NodePath != "parent/0/90" || parsed.Nodes[2].NodePath != "child/0/200" {
		t.Fatalf("node paths = %s %s %s", parsed.Nodes[0].NodePath, parsed.Nodes[1].NodePath, parsed.Nodes[2].NodePath)
	}
	if parsed.ConcurrencyPolicy != PolicyQueue {
		t.Fatalf("policy = %q", parsed.ConcurrencyPolicy)
	}
}

func TestSnapshotRejectsIncompatibleAndInvalid(t *testing.T) {
	cfg := testSnapshotConfig(t, PolicySkip)
	snap, err := NewUnsavedSnapshot("R-abc", "snap-1", "", 1700000000, cfg)
	if err != nil {
		t.Fatalf("NewUnsavedSnapshot() error = %v", err)
	}

	// Incompatible schema version in persisted JSON.
	var raw map[string]interface{}
	if err := json.Unmarshal(snap.ConfigJSON, &raw); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	raw["schema_version"] = 2
	badSchema, _ := json.Marshal(raw)
	if _, err := ParseSnapshotConfig(badSchema); !errors.Is(err, ErrSnapshotIncompatible) {
		t.Fatalf("schema 2 err = %v, want ErrSnapshotIncompatible", err)
	}

	// Invalid JSON.
	if _, err := ParseSnapshotConfig([]byte(`{bad`)); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("invalid json err = %v", err)
	}
	// Trailing data.
	if _, err := ParseSnapshotConfig(append(append([]byte{}, snap.ConfigJSON...), []byte(` {}`)...)); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("trailing data err = %v", err)
	}
	// Empty JSON.
	if _, err := ParseSnapshotConfig(nil); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("empty err = %v", err)
	}
	// Unknown field.
	withUnknown := strings.Replace(string(snap.ConfigJSON), `"schema_version":1`, `"schema_version":1,"unknown":true`, 1)
	if _, err := ParseSnapshotConfig([]byte(withUnknown)); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("unknown field err = %v", err)
	}

	// Duplicate node path.
	dupPath := testSnapshotConfig(t, PolicySkip)
	dupPath.Nodes[2].NodePath = dupPath.Nodes[0].NodePath
	if err := ValidateSnapshotConfig(dupPath); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("duplicate path err = %v", err)
	}
	// Missing master node.
	noMaster := testSnapshotConfig(t, PolicySkip)
	noMaster.Nodes = append(noMaster.Nodes[:1], noMaster.Nodes[2:]...)
	if err := ValidateSnapshotConfig(noMaster); !errors.Is(err, ErrSnapshotIncomplete) {
		t.Fatalf("missing master err = %v", err)
	}
	// Version mismatch between repeated task ID.
	conflict := testSnapshotConfig(t, PolicySkip)
	conflict.Nodes = append(conflict.Nodes, conflict.Nodes[0])
	conflict.Nodes[3].NodePath = ParentNodePath(1, "90")
	conflict.Nodes[3].TaskVersion = 9
	if err := ValidateSnapshotConfig(conflict); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("version conflict err = %v", err)
	}
	// Invalid task data JSON.
	badData := testSnapshotConfig(t, PolicySkip)
	badData.Nodes[0].TaskData = json.RawMessage(`{not json`)
	if err := ValidateSnapshotConfig(badData); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("bad task data err = %v", err)
	}
	// Parent link mismatch.
	badLinks := testSnapshotConfig(t, PolicySkip)
	badLinks.Nodes[1].ParentTaskIds = nil
	if err := ValidateSnapshotConfig(badLinks); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("bad parent links err = %v", err)
	}
	// Row/config mismatch detected on decode.
	snap.TaskVersion = 4
	if _, err := snap.DecodeSnapshotConfig(); !errors.Is(err, ErrSnapshotInvalid) {
		t.Fatalf("row/config mismatch err = %v", err)
	}
}

func TestNodeExecutionIDDeterministic(t *testing.T) {
	a := ComputeNodeExecutionID("R-abc", "master/100", "100", 0)
	b := ComputeNodeExecutionID("R-abc", "master/100", "100", 0)
	if a != b || !strings.HasPrefix(a, "N-") || len(a) != 42 {
		t.Fatalf("node id = %q / %q", a, b)
	}
	c := ComputeNodeExecutionID("R-abc", "master/100", "100", 1)
	if a == c {
		t.Fatal("different NodeRetrySeq must change NodeExecutionID")
	}
	d := ComputeNodeExecutionID("R-abc", "parent/0/90", "90", 0)
	if a == d {
		t.Fatal("different NodePath must change NodeExecutionID")
	}
	if MasterNodePath("100") != "master/100" || ParentNodePath(2, "9") != "parent/2/9" || ChildNodePath(1, "8") != "child/1/8" {
		t.Fatal("node path format mismatch")
	}
}

func TestExpandRootNodes(t *testing.T) {
	cfg := testSnapshotConfig(t, PolicySkip)
	nodes, err := ExpandRootNodes("R-abc", "snap-1", 7, 1700000000, cfg)
	if err != nil {
		t.Fatalf("ExpandRootNodes() error = %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("len(nodes) = %d, want 3", len(nodes))
	}
	seen := map[string]bool{}
	for i, n := range nodes {
		if n.Status != NodePending || n.NodeRetrySeq != 0 || n.ShardID != 7 || n.SnapshotID != "snap-1" ||
			n.RootExecutionID != "R-abc" || n.CreatedAt != 1700000000 || n.UpdatedAt != 1700000000 {
			t.Fatalf("node[%d] = %+v", i, n)
		}
		if n.NodePath != cfg.Nodes[i].NodePath || n.TaskID != cfg.Nodes[i].TaskID || n.Role != cfg.Nodes[i].Role {
			t.Fatalf("node[%d] mismatch: %+v", i, n)
		}
		if seen[n.NodeExecutionID] {
			t.Fatalf("duplicate node id %s", n.NodeExecutionID)
		}
		seen[n.NodeExecutionID] = true
	}
}
