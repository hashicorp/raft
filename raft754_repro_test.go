package raft

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// failingRenameFSM is an FSM whose snapshot Persist writes state and then
// blocks the final snapshot rename, mimicking a snapshot directory that
// became read-only (or a full disk) after the temp snapshot was created.
// It closes the sink with `defer sink.Close()`, the pattern from #754, so
// the first Close's error is dropped by the caller.
type failingRenameFSM struct{}

func (f *failingRenameFSM) Apply(*Log) interface{} { return nil }

func (f *failingRenameFSM) Snapshot() (FSMSnapshot, error) {
	return &failingRenameSnapshot{}, nil
}

func (f *failingRenameFSM) Restore(io.ReadCloser) error { return nil }

// failingRenameSnapshot is an FSMSnapshot that blocks the rename
// FileSnapshotSink.Close performs: it creates the destination directory
// (non-empty) so os.Rename fails. The test runs as root, so a read-only
// directory would not block the rename.
type failingRenameSnapshot struct{}

func (s *failingRenameSnapshot) Persist(sink SnapshotSink) error {
	if _, err := sink.Write([]byte("snapshot-data")); err != nil {
		_ = sink.Cancel()
		return err
	}
	if fileSink, ok := sink.(*FileSnapshotSink); ok {
		dest := strings.TrimSuffix(fileSink.dir, tmpSuffix)
		if err := os.MkdirAll(dest, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dest, "blocker"), []byte("x"), 0o644); err != nil {
			return err
		}
	}
	defer sink.Close()
	return nil
}

func (s *failingRenameSnapshot) Release() {}

// TestRecoverCluster754_SnapshotSaveFails is a regression test for #754:
// when the recovery snapshot cannot be saved, RecoverCluster must return
// an error and must not delete the log.
func TestRecoverCluster754_SnapshotSaveFails(t *testing.T) {
	conf := inmemConfig(t)
	conf.LocalID = "node1"

	snaps, err := NewFileSnapshotStore(t.TempDir(), 1, io.Discard)
	if err != nil {
		t.Fatalf("failed to create snapshot store: %v", err)
	}

	logs := NewInmemStore()
	stable := NewInmemStore()
	for i := uint64(1); i <= 10; i++ {
		if err := logs.StoreLog(&Log{Index: i, Term: 1, Type: LogCommand, Data: []byte("x")}); err != nil {
			t.Fatalf("failed to store log %d: %v", i, err)
		}
	}
	if err := stable.SetUint64(keyCurrentTerm, 1); err != nil {
		t.Fatalf("failed to set current term: %v", err)
	}

	_, trans := NewInmemTransport(ServerAddress("127.0.0.1:1"))
	configuration := Configuration{
		Servers: []Server{{ID: "node1", Address: "127.0.0.1:1", Suffrage: Voter}},
	}

	err = RecoverCluster(conf, &failingRenameFSM{}, logs, stable, snaps, trans, configuration)
	if err == nil {
		t.Fatalf("RecoverCluster should fail when the recovery snapshot cannot be saved, but it returned nil")
	}
	t.Logf("RecoverCluster failed as expected: %v", err)

	first, err := logs.FirstIndex()
	if err != nil {
		t.Fatalf("failed to get first log index: %v", err)
	}
	last, err := logs.LastIndex()
	if err != nil {
		t.Fatalf("failed to get last log index: %v", err)
	}
	if first != 1 || last != 10 {
		t.Fatalf("expected logs 1..10 to be kept, got first=%d last=%d", first, last)
	}

	list, err := snaps.List()
	if err != nil {
		t.Fatalf("failed to list snapshots: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("expected no snapshots to be installed, got %d", len(list))
	}
}
